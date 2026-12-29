//! Idle heartbeats and failure detection share the same peer measurements.
use super::StorageNode;
use crate::RefusalAudit;
use crate::storage::AuditArchive;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use xcore::clock::between;
use xcore::lock::Locked;

/// A missing setting follows measured Storage round trips independently.
#[derive(Clone, Copy, Debug, Default)]
pub struct Cadence {
    /// Explicit idle heartbeat interval.
    pub beat: Option<Duration>,
    /// Explicit interval without a reply.
    pub silence: Option<Duration>,
    /// Explicit renewal interval for a witnessed writer.
    pub witness_renew: Option<Duration>,
    /// Maximum delay before reconsidering a refused reservation.
    pub witness_retry: Option<Duration>,
}

impl Cadence {
    /// Initial heartbeat and silence before any peer has answered.
    #[must_use]
    pub fn initial(self, timeout: Duration) -> (Duration, Duration) {
        self.intervals(timeout, Duration::ZERO)
    }

    fn retry(self, remaining: Duration, silence: Duration) -> Duration {
        let cap = self
            .witness_retry
            .filter(|d| !d.is_zero())
            .unwrap_or(silence);
        remaining.min(cap)
    }

    fn renewal(self, silence: Duration, reply: Duration, timeout: Duration) -> Duration {
        self.witness_renew
            .filter(|d| !d.is_zero())
            .unwrap_or_else(|| {
                // Allow four witness round trips, with a floor from peer discovery.
                (silence / 4)
                    .max(reply.saturating_mul(4).min(timeout))
                    .max(Duration::from_nanos(1))
            })
    }

    fn intervals(self, timeout: Duration, slowest: Duration) -> (Duration, Duration) {
        // Keep room for ten beats at startup. Even the slowest automatic
        // sender beats twice within a cold listener's budget at equal timeout.
        let budget = (timeout / 5 + slowest.saturating_mul(4))
            .min(timeout)
            .max(Duration::from_nanos(1));
        let silence = self.silence.unwrap_or_else(|| {
            self.beat
                .map_or(budget, |beat| budget.max(beat.saturating_mul(10)))
        });
        let beat = self
            .beat
            .unwrap_or_else(|| (budget.min(silence) / 10).max(Duration::from_nanos(1)));
        (beat, silence)
    }
}

/// One smoothed estimate per listed peer. A fast peer cannot mask a slow one.
pub(super) struct Measured {
    policy: Cadence,
    samples: Vec<Option<Duration>>,
    intervals: (Duration, Duration),
}

impl Measured {
    fn new(policy: Cadence, timeout: Duration, count: usize) -> Self {
        Self {
            policy,
            samples: vec![None; count],
            intervals: policy.initial(timeout),
        }
    }

    fn record(&mut self, place: usize, elapsed: Duration, timeout: Duration) {
        let sample = &mut self.samples[place];
        *sample = Some(sample.map_or(elapsed, |old| old.saturating_sub(old / 4) + elapsed / 4));
        let slowest = self
            .samples
            .iter()
            .flatten()
            .copied()
            .max()
            .unwrap_or_default();
        self.intervals = self.policy.intervals(timeout, slowest);
    }
}

impl StorageNode {
    /// Each record its databases refuse told to `audit`, while it is the
    /// primary. Said once, before [`StorageNode::start`].
    pub fn audit_refusals(&self, audit: Arc<dyn RefusalAudit>) {
        self.refusals.get_or_init(|| audit);
    }

    /// Its audit archived once kept `window`, while it is the primary. Said
    /// once, before [`StorageNode::start`].
    pub fn archive_audit(&self, window: Duration, archive: Arc<dyn AuditArchive>) {
        self.archiving.get_or_init(|| (window, archive));
    }

    /// Install once before starting peer discovery. Explicit timings supplied
    /// to the constructor continue to apply when no policy is installed.
    pub fn configure_cadence(&self, policy: Cadence) {
        self.cadence.get_or_init(|| {
            Mutex::new(Measured::new(
                policy,
                self.timings.timeout,
                self.listed.len(),
            ))
        });
    }

    pub(super) fn observed(&self, place: usize, started: i128) {
        if let Some(state) = self.cadence.get() {
            let elapsed = between(started, self.clock.monotonic_nanos());
            state.locked().record(place, elapsed, self.timings.timeout);
        }
    }

    fn witness_policy(&self) -> (Cadence, Duration) {
        self.cadence.get().map_or_else(
            || (Cadence::default(), self.timings.silence),
            |state| {
                let state = state.locked();
                (state.policy, state.intervals.1)
            },
        )
    }

    pub(super) fn witness_retry(&self, remaining: Duration) -> Duration {
        let (policy, silence) = self.witness_policy();
        policy.retry(remaining, silence)
    }

    pub(super) fn witness_renewal(&self, reply: Duration) -> Duration {
        let (policy, silence) = self.witness_policy();
        policy.renewal(silence, reply, self.timings.timeout)
    }

    pub(super) fn beat(&self) -> Duration {
        self.cadence
            .get()
            .map_or(self.timings.beat, |state| state.locked().intervals.0)
    }

    pub(super) fn silence(&self) -> Duration {
        self.cadence
            .get()
            .map_or(self.timings.silence, |state| state.locked().intervals.1)
    }
}

#[cfg(test)]
mod tests {
    use super::{Cadence, Measured};
    use std::time::Duration;

    #[test]
    fn contention_wait_is_bounded_by_peer_silence_or_the_configured_limit() {
        let ms = Duration::from_millis;
        let mut policy = Cadence::default();
        assert_eq!(policy.retry(ms(700), ms(2000)), ms(700));
        assert_eq!(policy.retry(Duration::MAX, ms(800)), ms(800));
        policy.witness_retry = Some(ms(500));
        assert_eq!(policy.retry(ms(700), ms(2000)), ms(500));
        assert_eq!(policy.retry(ms(20), ms(2000)), ms(20));
        assert_eq!(policy.retry(ms(0), ms(2000)), ms(0));
    }

    #[test]
    fn renewal_tracks_peers_and_witness_unless_overridden() {
        let ms = Duration::from_millis;
        let mut policy = Cadence::default();
        assert_eq!(policy.renewal(ms(2000), ms(0), ms(2000)), ms(500));
        assert_eq!(policy.renewal(ms(800), ms(10), ms(2000)), ms(200));
        assert_eq!(policy.renewal(ms(800), ms(150), ms(2000)), ms(600));
        assert_eq!(policy.renewal(ms(800), ms(900), ms(2000)), ms(2000));
        policy.witness_renew = Some(ms(700));
        assert_eq!(policy.renewal(ms(800), ms(900), ms(2000)), ms(700));
    }

    #[test]
    fn overrides_survive_slow_peer_samples() {
        let ms = Duration::from_millis;
        for (beat, silence, expected) in [
            (Some(ms(100)), None, (ms(100), ms(3000))),
            (None, Some(ms(1000)), (ms(100), ms(1000))),
            (Some(ms(20)), Some(ms(700)), (ms(20), ms(700))),
        ] {
            let mut measured = Measured::new(
                Cadence {
                    beat,
                    silence,
                    ..Cadence::default()
                },
                ms(5000),
                1,
            );
            measured.record(0, ms(500), ms(5000));
            assert_eq!(measured.intervals, expected);
        }
    }

    #[test]
    fn slowest_peer_sets_both_intervals_and_recovers_gradually() {
        let ms = Duration::from_millis;
        let mut measured = Measured::new(Cadence::default(), ms(2500), 2);
        assert_eq!(measured.intervals, (ms(50), ms(500)));
        measured.record(1, ms(100), ms(2500));
        measured.record(0, ms(10), ms(2500));
        assert_eq!(measured.intervals, (ms(90), ms(900)));
        measured.record(1, ms(20), ms(2500));
        assert_eq!(measured.intervals, (ms(82), ms(820)));
        measured.record(0, ms(2300), ms(2500));
        assert_eq!(measured.intervals, (ms(250), ms(2500)));
    }
}
