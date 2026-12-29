//! How the Storage nodes settle which is the primary (`super`): each asks
//! every one listed what it is now and follows a primary that answers.
//! A witnessed pair requires an independent grant. By default a node is
//! promoted only where every one listed answered, none is a primary, and
//! it is the one to be — and, the epoch it asks for said, asked again, none
//! holds that epoch or a later one and it is the one to be still. A primary that does not answer is
//! waited for; one that stopped in order handed over to its successor
//! (`super::succession`).

mod asked;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use xcore::lock::Locked;

use super::super::embedded::Embedded;
use super::succession::Ended;
use super::{Bootstrap, Copied, POSITION, Primary, Role, Standing, StorageNode, Turn};
use crate::{EncryptedStore, PersistError};

/// By what a Storage node is to be promoted, as it asks the others whether
/// it is alone in its epoch ([`StorageNode::unrivalled`]).
#[derive(Clone, Copy)]
pub(super) enum Asking {
    /// By what each of those listed holds, no primary among them.
    Elected,
    /// By its primary, which stopped in order and named it: the primary's
    /// place, where it acknowledged the epoch this one kept.
    Named { acknowledged: Option<usize> },
}

/// What one Storage node listed answered, at its place in the list.
pub(super) struct Answered {
    pub place: usize,
    pub address: String,
    pub standing: Standing,
}

impl StorageNode {
    /// Settle, and keep settling, until stopped.
    pub(super) fn find(self: Arc<Self>) {
        while !self.stopping() {
            if self.primary().is_some() {
                self.keep_primary();
                continue;
            }
            let answered = self.standings();
            let epoch = self.held().epoch;
            let primary = answered.iter().find(|answer| {
                answer.standing.primary
                    && answer.standing.process != self.process
                    && answer.standing.epoch >= epoch
            });
            if let Some(primary) = primary {
                if let Some(witness) = self.witness() {
                    witness.following();
                }
                let (address, epoch) = (primary.address.clone(), primary.standing.epoch);
                if let Err(problem) = self.stand_by(&address, epoch) {
                    self.told(&format!("could not follow {address}: {problem}"));
                    self.rest(self.beat());
                    continue;
                }
                let place = primary.place;
                let ended = self.follow(&address);
                if self.stopping() {
                    continue;
                }
                self.stand(Role::Finding);
                match ended {
                    Ended::Succeeding(epoch, acknowledged) => {
                        self.succeed(epoch, acknowledged.then_some(place));
                    }
                    Ended::Deferring => self.rest(self.beat()),
                    Ended::Lost(why) => self.turned(Turn::PrimaryLost, epoch, &why),
                }
                continue;
            }
            if self.promoting(&answered, epoch) {
                continue;
            }
            self.rest(self.beat());
        }
    }

    /// Promoted where it is the one to be ([`StorageNode::promotes`]), in the
    /// epoch after the latest of `epoch`, its own, and those `answered`: that
    /// epoch promised first ([`StorageNode::promise`]), and the others asked
    /// again ([`StorageNode::unrivalled`]). Whether it was the one, promoted
    /// or not; one not promoted promises nothing more and rests a beat, so
    /// two that each found the other in its epoch do not ask on at once.
    pub(super) fn promoting(&self, answered: &[Answered], epoch: u64) -> bool {
        if !self.promotes(answered) {
            return false;
        }
        let latest = answered.iter().map(|a| a.standing.epoch).max();
        let next = latest.unwrap_or(0).max(epoch).saturating_add(1);
        // Never advance the local epoch for a refused witness claim. A
        // partitioned follower must still be able to rejoin the live writer.
        let promoted = if self.witness().is_some() {
            self.promote(next)
        } else {
            self.promise(next);
            let promoted = self
                .unrivalled(next, Asking::Elected)
                .and_then(|()| self.promote(next));
            self.promise(0);
            promoted
        };
        if let Err(problem) = promoted {
            self.told(&format!("could not be promoted: {problem}"));
            self.rest(self.beat());
        }
        true
    }

    /// Whether it is alone in `epoch`, which its standing says already: every
    /// Storage node listed, asked again, answers, none is a primary and none
    /// other holds `epoch` or a later one. Two may each be the one to promote
    /// by what they saw — one asked while the other was not ready, the other
    /// once it was — and each says the epoch before it asks again, so the one
    /// asking second finds the other's: at most one is promoted in an epoch,
    /// with no witness, as every one listed answers (ADR-0056, amendment
    /// 2026-11-22).
    ///
    /// **One elected** is alone only while no primary is handing over, and
    /// while it is the one to be by what each holds now ([`ranked`]), not by
    /// what it saw before.
    ///
    /// **One named by its primary** holds every write it took. The primary
    /// is not asked where it acknowledged the epoch kept: it read that epoch
    /// kept, so started again it can never be promoted in it
    /// (`super::succession`; ADR-0056, amendment 2026-11-24). Nor is another
    /// that says that same epoch in its way then: it was not elected before
    /// the hand-over ended, and the epoch was kept by then, so it finds it
    /// kept as it asks again, and is refused.
    ///
    /// # Errors
    ///
    /// The Storage node in its way, or that one listed did not answer again.
    pub(super) fn unrivalled(&self, epoch: u64, asking: Asking) -> Result<(), PersistError> {
        let excused = match asking {
            Asking::Named { acknowledged } => acknowledged,
            Asking::Elected => None,
        };
        let answered = self.standings_but(excused);
        let holds = |standing: &Standing| {
            standing.epoch > epoch || (standing.epoch == epoch && excused.is_none())
        };
        let rival = answered.iter().find(|a| {
            a.standing.process != self.process && (a.standing.primary || holds(&a.standing))
        });
        let every = (0..self.listed.len())
            .filter(|place| Some(*place) != excused)
            .all(|place| answered.iter().any(|a| a.place == place));
        let reason = match rival {
            Some(rival) if rival.standing.primary => format!(
                "{} is the primary, epoch {}",
                rival.address, rival.standing.epoch
            ),
            Some(rival) => format!(
                "{} holds epoch {} already",
                rival.address, rival.standing.epoch
            ),
            None if !every => "not every Storage node listed answered again".to_string(),
            None if matches!(asking, Asking::Elected) => {
                let handing = answered.iter().find(|a| a.standing.stopping);
                let first = self.ranked(&answered);
                match (handing, first) {
                    (Some(handing), _) => {
                        format!("{} is stopping, and hands over", handing.address)
                    }
                    (None, Some(first)) if first.standing.process != self.process => {
                        format!("{} is ahead of it", first.address)
                    }
                    (None, _) => return Ok(()),
                }
            }
            None => return Ok(()),
        };
        Err(PersistError::Failed { reason })
    }

    /// A standby of the primary at `address` from now, in its `epoch`. One
    /// that holds no history's writes — started empty, or a former primary,
    /// which gave up its positions when promoted — is copied whole by
    /// whichever primary it follows, so it is copying first, kept durable
    /// before that epoch: a standby waiting for its first whole copy is never
    /// ready, never promoted, and never taken for one holding the epoch's
    /// Ledger (ADR-0056, amendment 2026-11-15).
    ///
    /// # Errors
    ///
    /// Where copying or the epoch could not be kept: it takes up no role.
    pub(super) fn stand_by(&self, address: &str, epoch: u64) -> Result<(), PersistError> {
        if self.copies.history() == 0 && self.bootstrap().is_ready() {
            self.bootstrapped(Bootstrap::Copying, &[])?;
        }
        self.take_up(Role::Standby(address.to_string()), epoch)
    }

    /// Whether this node is the one promoted: only where every Storage node
    /// listed answered and none of them is a primary, serving or stopping in
    /// order and not yet done handing over, and then the one
    /// ranked first for recovery in the latest epoch, among
    /// those ready — none copying or catching up, whose pages may reflect a
    /// write in part (ADR-0056, amendment 2026-11-12). A primary that does
    /// not answer is waited for, never replaced: with no witness, a primary
    /// cut off from the others would serve on beside the one promoted (the
    /// owner, 2026-11-08; ADR-0056, amendment 2026-11-08).
    fn promotes(&self, answered: &[Answered]) -> bool {
        let every = (0..self.listed.len()).all(|place| answered.iter().any(|a| a.place == place));
        // Only a ready, positioned replica of an established history may
        // stand alone. Never elect a blank disk or a partial bootstrap.
        let replica =
            self.witness().is_some() && self.copies.history() != 0 && self.held().epoch != 0;
        let primary = |a: &Answered| a.standing.primary || a.standing.stopping;
        if (!every && !replica) || answered.iter().any(primary) {
            return false;
        }
        let Some(me) = answered.iter().find(|a| a.standing.process == self.process) else {
            return false;
        };
        if !me.standing.bootstrap.is_ready() {
            return false;
        }
        self.ranked(answered).map(|first| first.place) == Some(me.place)
    }

    /// The one ranked first for recovery of those `answered` that are ready:
    /// of the latest epoch, the returning writer, then the one holding most,
    /// then the first listed. Its own epoch is the one it kept, never one it
    /// promised.
    fn ranked<'a>(&self, answered: &'a [Answered]) -> Option<&'a Answered> {
        let kept = self.held().epoch;
        let ready = answered.iter().filter(|a| a.standing.bootstrap.is_ready());
        ready.max_by_key(|answer| {
            let state = &answer.standing;
            let epoch = if state.process == self.process {
                kept
            } else {
                state.epoch
            };
            // A new disk has epoch zero. A follower without a history is
            // marked Copying *before* taking the primary's epoch (stand_by).
            // Promotion clears the positions and a clean stop restores them.
            // Thus a ready, unpositioned store in an established epoch is
            // the returning writer. Its counters reset, its Ledger did not.
            let returning_writer = epoch != 0 && state.history == 0;
            (
                epoch,
                returning_writer,
                state.held(),
                std::cmp::Reverse(answer.place),
            )
        })
    }

    /// Promoted in `epoch`: the epoch kept first, durable, then its
    /// databases opened over what it copied, its writes numbered on in the
    /// history it followed — a new one where it followed none — its watch
    /// keeping its `[tuning] storage_unwaited` of what none waits on, its
    /// writer its `[tuning] storage_writer_kept` bytes of the records it
    /// writes, and its positions given up, so a copy of another primary
    /// later starts whole. Each position is given up by a write not synced
    /// on its own: every write is durable in order, so the first it makes
    /// durable as the primary makes that durable first, and a process gone
    /// before any holds the databases as its positions say (open problem
    /// 141; until 2026-11-24 three durable writes one after another).
    ///
    /// # Errors
    ///
    /// Where it is not ready — copying or catching up, its pages perhaps
    /// reflecting a write in part — the epoch cannot be kept or its
    /// databases not opened: it is not promoted then.
    pub(super) fn promote(&self, epoch: u64) -> Result<(), PersistError> {
        let bootstrap = self.bootstrap();
        if !bootstrap.is_ready() {
            return Err(PersistError::Failed {
                reason: format!(
                    "a standby {}: what it holds is not yet one state of its primary's",
                    bootstrap.said(self.copies.next())
                ),
            });
        }
        if let Some(witness) = self.witness() {
            witness.acquire(self)?;
        }
        self.keep_epoch(epoch)?;
        if self.copies.history() == 0 {
            self.copies.restart(
                u128::from_be_bytes(codec::random::array()),
                [1; super::DATABASES],
            );
        }
        for engine in &self.engines {
            engine.apply_deferred(&[(POSITION, None)])?;
        }
        let opened = |at: usize| {
            let copied = Copied::new(Arc::clone(&self.engines[at]), at, Arc::clone(&self.copies));
            let store = EncryptedStore::open(copied, self.keys.as_ref(), &self.kek)?;
            if let Some(audit) = self.refusals.get() {
                store.audit_refusals(Arc::clone(audit));
            }
            Ok::<_, PersistError>(store)
        };
        let clock = Arc::clone(&self.clock);
        let mut primary: Primary = Embedded::unreleased(opened(0)?, opened(1)?, opened(2)?, clock)?;
        primary.in_epoch(epoch);
        primary.keep_unwaited(self.timings.unwaited);
        primary.keep_written(self.timings.writer_kept);
        // Its first role in this run is the primary: no other led the cluster
        // while it ran, so the whole of it has restarted, and an activation of
        // the debugger does not outlast that (`debugger`).
        if !self.settled_before.load(Ordering::Acquire) {
            primary.end_activation()?;
        }
        if let Some((window, archive)) = self.archiving.get() {
            primary.archive_audit(*window, Arc::clone(archive));
        }
        if let Some(witness) = self.witness() {
            witness.activate(epoch);
            primary.require_replica(Arc::clone(&self.copies), epoch);
        }
        self.take_up(Role::Primary(Arc::new(primary)), epoch)?;
        self.turned(Turn::Promoted, epoch, "promoted: the primary from now");
        Ok(())
    }

    /// Wait `most`, or until stopped: a stop wakes it at once.
    pub(super) fn rest(&self, most: Duration) {
        self.settle_while(most, || !self.stopping());
    }

    /// `what` kept as the last thing it has to say of its standing, which
    /// what it says of itself ends with ([`StorageNode::said`]).
    pub(super) fn told(&self, what: &str) {
        *self.last.locked() = Some(what.to_string());
    }
}
