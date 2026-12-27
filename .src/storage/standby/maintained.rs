//! What a Storage node does while it is the primary (`super::finding`):
//! hold its place — by its witness's grant, or by asking the others — and
//! maintain its Ledger.
//!
//! **Every Debatch sealed before it was promoted is published at once.** The
//! node that sealed one, or the primary it sealed it on, may be gone, and
//! the seal alone decides that its children are delivered
//! (`super::super::commit::spool`). They are published a page at a time to
//! the last, beside the operations it serves, and each page wakes whoever
//! waits on the queues it moved. Then it looks again each silence.
//!
//! **Beside a witness on a thread of its own.** A write there waits for the
//! standby's receipt, as long as the grant lasts, and a grant is renewed
//! meanwhile. Until 2026-12-25 a witnessed primary was never maintained: a
//! Debatch sealed by a primary that died left its children unpublished. A
//! primary whose standby has not confirmed yet takes no write, so its
//! maintenance goes on as that receipt comes.

use std::sync::Arc;

use xcore::clock::{between, nanos};
use xcore::told::told;

use super::served::lending;
use super::witness::Witness;
use super::{Primary, Role, StorageNode};
use crate::PersistError;

/// What one event of maintenance left.
enum Maintained {
    /// A page was published: another may follow.
    More,
    /// Nothing is left to publish, or it failed, told in its standing.
    Done,
    /// Refused before it was written: no standby confirms its writes now.
    Unconfirmed,
}

impl StorageNode {
    /// While the primary: its place held and its Ledger maintained. By its
    /// witness's grant, until it stops or is fenced; with none, for one
    /// silence, after which its caller asks again.
    pub(super) fn keep_primary(&self) {
        let Some(primary) = self.primary() else {
            return;
        };
        match self.witness() {
            Some(witness) => self.keep_witnessed(witness, &primary),
            None => self.keep_unwitnessed(&primary),
        }
    }

    /// Its grant renewed until it stops or a renewal is refused: fenced
    /// then, and every loan given back before its next role.
    fn keep_witnessed(&self, witness: &Witness, primary: &Arc<Primary>) {
        std::thread::scope(|scope| {
            let maintaining = std::thread::Builder::new()
                .name("xmip-storage-maintenance".to_string())
                .spawn_scoped(scope, || self.maintaining(primary));
            told(maintaining, "a witnessed primary's maintenance thread");
            loop {
                self.rest(witness.renew_after());
                if self.stopping() {
                    return;
                }
                if !witness.renew(self) {
                    witness.fence();
                    self.told("writer fenced: witness lease not renewed");
                    self.stand(Role::Finding);
                    return;
                }
            }
        });
        if !self.stopping() {
            self.drain_fenced();
        }
    }

    /// Its Ledger maintained for as long as it is this primary: to the last
    /// page, then once each silence, and at once as a standby's first
    /// receipt lets it write.
    fn maintaining(&self, primary: &Arc<Primary>) {
        let current = || {
            let held = self.primary();
            !self.stopping() && held.is_some_and(|held| Arc::ptr_eq(&held, primary))
        };
        while current() {
            match self.maintained(primary) {
                Maintained::More => {}
                Maintained::Done => self.settle_while(self.silence(), current),
                Maintained::Unconfirmed => {
                    self.settle_while(self.silence(), || current() && !self.confirmed());
                }
            }
        }
    }

    /// Its Ledger maintained to the last page, within the silence, then the
    /// others asked once it has passed: it steps down where one is the
    /// primary of a later epoch.
    fn keep_unwitnessed(&self, primary: &Arc<Primary>) {
        let now = || self.clock.monotonic_nanos();
        let asking = now().saturating_add(nanos(self.silence()));
        while now() < asking && matches!(self.maintained(primary), Maintained::More) {}
        self.rest(between(now(), asking));
        // Woken by its stop: it asks nobody, a stop never waits on another.
        if self.stopping() {
            return;
        }
        let epoch = self.held().epoch;
        let later = self.standings().into_iter().any(|answer| {
            answer.standing.primary
                && answer.standing.process != self.process
                && answer.standing.epoch > epoch
        });
        // A probe started before stop can see the successor just promoted.
        // Leave the stop in charge of the handover and its final report.
        if later && !self.stopping() {
            self.told("stepped down: another Storage node is the primary of a later epoch");
            self.stand(Role::Finding);
        }
    }

    /// One event of maintenance, counted as an operation under way, so a
    /// stop hands its writes on with the rest.
    fn maintained(&self, primary: &Primary) -> Maintained {
        let _under_way = lending(self);
        if self.stopping() {
            return Maintained::Done;
        }
        match primary.maintain() {
            Ok(true) => Maintained::More,
            Ok(false) => Maintained::Done,
            Err(PersistError::Standby { .. }) => Maintained::Unconfirmed,
            Err(error) => {
                self.told(&format!("Storage maintenance failed: {error}"));
                Maintained::Done
            }
        }
    }

    /// Whether its standby confirms its writes now.
    pub(super) fn confirmed(&self) -> bool {
        self.copies
            .confirm(self.copies.active_epoch(), None)
            .is_ok()
    }
}
