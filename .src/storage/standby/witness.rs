//! Optional arbitration for a pair. The third node runs its own independent
//! Xmip Storage endpoint. Its durable, conditional claims are already fenced
//! and serialized across authenticated clients. No payload goes to it.
use super::super::{Claim, Reservation, StorageClient, XmipStorage};
use super::{Copies, DATABASES, StorageNode};
use crate::PersistError;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use xcore::clock::{between, nanos};
use xcore::lock::{Locked, Waited};
use xcore::told::told;
use xcore::{Clock, XmipJourneyId};

pub(super) struct Witness {
    client: StorageClient,
    /// Its node's Clock, which each reading below is of.
    clock: Arc<dyn Clock>,
    pub(super) set: u128,
    pub(super) address: String,
    state: Mutex<State>,
    moved: Condvar,
}

#[derive(Default)]
struct State {
    /// The claim it holds, and the reading its authority ends at.
    grant: Option<(Claim, i128)>,
    renew_after: Duration,
    /// The reading before which it is not asked again.
    retry: Option<i128>,
    round_trip: Duration,
    // Epoch and durable next numbers on the authenticated peer.
    replica: Option<(u64, [u64; DATABASES])>,
    active: Option<u64>,
}

impl State {
    fn observed(&mut self, elapsed: Duration) {
        // React immediately to a slow reply and recover gradually.
        self.round_trip = elapsed.max(self.round_trip.saturating_sub(self.round_trip / 4));
    }
}

fn refused(reason: &str) -> PersistError {
    PersistError::Standby {
        reason: reason.into(),
    }
}

impl StorageNode {
    /// Require a separate, durable Xmip witness before this pair can serve.
    /// Call before starting either peer. Reserve the same nonzero claim key
    /// on the independent witness for both members of this pair.
    ///
    /// # Errors
    /// A duplicate, invalid or late configuration, or an invalid TLS identity.
    pub fn require_witness(
        &self,
        address: &str,
        set: u128,
        identity: &tls::Identity,
    ) -> Result<(), PersistError> {
        if self.listed.len() != 2
            || self.listed.iter().any(|a| a == address)
            || set == 0
            || self.finding.locked().is_some()
            || !self.is_finding()
        {
            return Err(refused(
                "a witness needs two peers and an independent endpoint before startup",
            ));
        }
        let client = StorageClient::new(
            &[address.to_owned()],
            identity,
            self.timings.timeout,
            self.timings.pass_over,
        )?;
        self.copies
            .witness
            .set(Witness {
                client,
                clock: Arc::clone(&self.clock),
                address: address.to_owned(),
                set,
                state: Mutex::default(),
                moved: Condvar::new(),
            })
            .map_err(|_duplicate| refused("witness already configured"))
    }

    // No earlier writer can retain a loan while the next one opens the engines.
    pub(super) fn drain_fenced(&self) {
        use std::sync::atomic::Ordering;
        let busy = || {
            !self.stopping()
                && (self.lent.load(Ordering::SeqCst) != 0
                    || self.shipping.load(Ordering::SeqCst) != 0)
        };
        self.copies.wake();
        while busy() {
            self.settle_while(self.silence(), busy);
        }
    }

    pub(super) fn probe_budget(&self) -> Duration {
        self.witness()
            .map_or_else(|| self.silence(), |w| w.probe_budget(self))
    }

    pub(super) fn witness(&self) -> Option<&Witness> {
        self.copies.witness.get()
    }

    pub(super) fn witness_key(&self) -> Option<(u128, String)> {
        self.witness().map(|w| (w.set, w.address.clone()))
    }

    /// Test the same admission condition as an engine write, without writing.
    /// A primary can serve reads before the first durable receipt reaches it.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn standby_confirmed(&self, epoch: u64) -> bool {
        self.copies.confirm(Some(epoch), None).is_ok()
    }

    pub(super) fn authorized(&self) -> bool {
        self.witness().is_none_or(Witness::valid)
    }
}

impl Witness {
    fn now(&self) -> i128 {
        self.clock.monotonic_nanos()
    }

    /// What is left until the reading `until`.
    fn left(&self, until: i128) -> Duration {
        between(self.now(), until)
    }

    pub(super) fn renew_after(&self) -> Duration {
        let state = self.state.locked();
        state.grant.as_ref().map_or(Duration::ZERO, |(_, until)| {
            state.renew_after.min(self.left(*until))
        })
    }

    fn valid(&self) -> bool {
        self.state
            .locked()
            .grant
            .as_ref()
            .is_some_and(|(_, until)| self.now() < *until)
    }

    // Give discovery the same time as the outstanding reservation. A live
    // peer may answer sooner. A silent one cannot add another full silence.
    fn probe_budget(&self, node: &StorageNode) -> Duration {
        let silence = node.silence();
        let retry = self.state.locked().retry;
        retry.map_or(silence, |due| self.left(due).max(node.beat()).min(silence))
    }

    pub(super) fn following(&self) {
        self.state.locked().retry = None;
    }

    fn await_retry(&self, node: &StorageNode) -> Result<(), PersistError> {
        let retry = self.state.locked().retry.take();
        if let Some(due) = retry {
            node.rest(self.left(due));
            if node.stopping() {
                return Err(refused("stopped before witness retry"));
            }
        }
        Ok(())
    }

    // The local budget begins BEFORE asking, and ends halfway through the
    // remote term. A late reply cannot extend authority by the network delay.
    pub(super) fn acquire(&self, node: &StorageNode) -> Result<(), PersistError> {
        self.await_retry(node)?;
        let process = node.process;
        let interval = node.witness_renewal(self.state.locked().round_trip);
        let start = self.now();
        let budget = interval.saturating_mul(3);
        let token = u128::from_be_bytes(codec::random::array());
        let asked = Claim::asked(
            XmipJourneyId::new(self.set),
            &format!("storage/{process}"),
            token,
        );
        let grant = match self.client.reserve(asked, budget.saturating_mul(2))? {
            Reservation::Granted(grant) => grant,
            Reservation::Busy(left) => {
                let delay = node.witness_retry(left);
                self.state.locked().retry = Some(self.now().saturating_add(nanos(delay)));
                return Err(refused("the witness still holds another writer"));
            }
        };
        let mut state = self.state.locked();
        state.observed(between(start, self.now()));
        if between(start, self.now()) >= budget {
            return Err(refused("late witness grant"));
        }
        state.renew_after = interval;
        state.grant = Some((grant, start.saturating_add(nanos(budget))));
        state.replica = None;
        state.active = None;
        drop(state);
        Ok(())
    }

    pub(super) fn renew(&self, node: &StorageNode) -> bool {
        let interval = node.witness_renewal(self.state.locked().round_trip);
        let Some((claim, until)) = self.state.locked().grant.clone() else {
            return false;
        };
        let start = self.now();
        if start >= until {
            return false;
        }
        let budget = interval.saturating_mul(3);
        let result = self
            .client
            .renew(std::slice::from_ref(&claim), budget.saturating_mul(2));
        match result {
            Ok(held) if held.len() == 1 => {
                let mut state = self.state.locked();
                state.observed(between(start, self.now()));
                // Given back or fenced while it was asked: no grant again.
                if state.grant.is_none()
                    || self.now() >= until
                    || between(start, self.now()) >= budget
                {
                    return false;
                }
                state.renew_after = interval;
                state.grant = Some((claim, start.saturating_add(nanos(budget))));
                true
            }
            Err(_) => between(start, self.now()) < budget && self.valid(),
            _ => false,
        }
    }

    pub(super) fn activate(&self, epoch: u64) {
        self.state.locked().active = Some(epoch);
    }

    pub(super) fn fence(&self) {
        let mut state = self.state.locked();
        state.grant = None;
        state.replica = None;
        drop(state);
        self.moved.notify_all();
    }

    /// The claim given back, its writer fenced first: the last act of a
    /// primary stopped in order once its successor holds every write and
    /// kept the next epoch, so the witness grants that one at once. Where the
    /// witness does not take it, the claim lapses as one of a primary gone.
    /// Until 2026-12-27 a planned stop always waited that out (open problem
    /// 705).
    pub(super) fn give_back(&self) {
        let held = self.state.locked().grant.take();
        self.fence();
        if let Some((claim, _)) = held {
            told(
                self.client.release(&claim),
                "a stopped primary's claim given back to its witness",
            );
        }
    }

    /// The standby holds each write before `next`, durable. Whether it is
    /// its first receipt since it began following: writes go on from it.
    pub(super) fn confirmed(&self, epoch: u64, next: [u64; DATABASES]) -> bool {
        let mut state = self.state.locked();
        if state.active != Some(epoch) {
            return false;
        }
        let first = state.replica.replace((epoch, next)).is_none();
        drop(state);
        self.moved.notify_all();
        first
    }

    pub(super) fn disconnected(&self, epoch: u64) {
        let mut state = self.state.locked();
        if state.active == Some(epoch) {
            state.replica = None;
            drop(state);
            self.moved.notify_all();
        }
    }

    fn wait(&self, epoch: u64, target: Option<(usize, u64)>) -> Result<(), PersistError> {
        let mut state = self.state.locked();
        loop {
            let Some((_, until)) = &state.grant else {
                return Err(refused("writer fenced"));
            };
            // A transport timeout cannot undo a local commit. The same owner
            // can still replicate it after reconnect. Wake on a receipt or
            // fencing, and recheck authority at each grant's own deadline.
            let left = self.left(*until);
            if left.is_zero() || state.active != Some(epoch) {
                return Err(refused(
                    "no current witness grant and durable standby confirmation",
                ));
            }
            if let Some((owner, next)) = state.replica
                && owner == epoch
                && target.is_none_or(|(db, number)| next[db] >= number)
            {
                return Ok(());
            }
            // Before the engine write there is nothing to replicate. Let the
            // caller retain the work instead of holding it through a timeout.
            // After the write only the durable position can settle the outcome.
            if target.is_none() {
                return Err(refused("write refused before commit: no confirmed standby"));
            }
            state = self.moved.waited_for(state, left).0;
        }
    }
}

impl Copies {
    pub(super) fn active_epoch(&self) -> Option<u64> {
        self.witness.get().and_then(|w| w.state.locked().active)
    }

    pub(in crate::storage) fn confirm(
        &self,
        epoch: Option<u64>,
        target: Option<(usize, u64)>,
    ) -> Result<(), PersistError> {
        if let (Some(witness), Some(epoch)) = (self.witness.get(), epoch) {
            witness.wait(epoch, target)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
