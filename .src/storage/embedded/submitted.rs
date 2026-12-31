//! What the embedded Storage node's one writer answered, as each operation
//! that submits to it reads the answer (`super::super::commit`): written,
//! a claim — once durable, or ahead of its sync with when it is durable —
//! the claims a Publication's node holds — answered before its sync, with
//! when it is durable — a verdict, once durable, with what its batch
//! worked for it, or what a Replay did.

use super::super::commit::{Done, Op};
use super::super::dead::Replayed;
use super::super::durable::Durable;
use super::super::record::{Claim, malformed};
use super::Embedded;
use crate::storage::ReceiveInput;
use crate::{Engine, PersistError};

impl<R: Engine + 'static, A: Engine> Embedded<R, A> {
    pub(in crate::storage) fn require_replica(
        &mut self,
        copies: std::sync::Arc<super::super::standby::Copies>,
        epoch: u64,
    ) {
        self.committer.admission = Some((copies, epoch));
    }

    pub(super) fn written(&self, op: Op) -> Result<(), PersistError> {
        self.committer.submit(op).map(drop)
    }

    pub(super) fn reserved(
        &self,
        claim: Claim,
        lease: std::time::Duration,
    ) -> Result<crate::storage::Reservation, PersistError> {
        let op = Op::Reserve(claim, super::nanos(lease));
        match self.committer.submit(op)? {
            Done::Claim(decision) => Ok(decision),
            _ => Err(malformed("the writer answered no reservation")),
        }
    }

    /// Only callers that wait for durability may act on the decision.
    pub(super) fn reserved_ahead(
        &self,
        claim: Claim,
        lease: std::time::Duration,
    ) -> Result<(crate::storage::Reservation, Durable), PersistError> {
        let op = Op::Claim {
            claim,
            lease_nanos: super::nanos(lease),
        };
        match self.committer.ahead(op)? {
            (Done::Claim(decision), durable) => Ok((decision, durable)),
            _ => Err(malformed("the writer answered no claim")),
        }
    }

    pub(super) fn held(&self, op: Op) -> Result<Vec<Claim>, PersistError> {
        match self.committer.submit(op)? {
            Done::Claims(held) => Ok(held),
            _ => Err(malformed("the writer answered no claims")),
        }
    }

    /// The claims a Publication's node holds, answered before its batch
    /// is synced, and when it is durable.
    pub(super) fn held_ahead(&self, op: Op) -> Result<(Vec<Claim>, Durable), PersistError> {
        match self.committer.ahead(op)? {
            (Done::Claims(held), durable) => Ok((held, durable)),
            _ => Err(malformed("the writer answered no claims")),
        }
    }

    /// What a receive that keeps its inputs was answered: whether more of
    /// them wait.
    pub(super) fn received(&self, input: ReceiveInput) -> Result<bool, PersistError> {
        let done = if matches!(input, ReceiveInput::Retain(..)) {
            self.committer.submit(Op::ReceiveInput(input))?
        } else {
            self.committer.ahead(Op::ReceiveInput(input))?.0
        };
        match done {
            Done::Yes(more) => Ok(more),
            _ => Err(malformed("missing Receive verdict")),
        }
    }

    /// The claims a Publication's node holds, as [`Self::held_ahead`]; none
    /// where its source was published before.
    pub(super) fn sourced(&self, op: Op) -> Result<(Option<Vec<Claim>>, Durable), PersistError> {
        match self.committer.ahead(op)? {
            (Done::Claims(held), durable) => Ok((Some(held), durable)),
            (Done::Written, durable) => Ok((None, durable)),
            _ => Err(malformed("missing source receipt")),
        }
    }

    pub(super) fn yes(&self, op: Op) -> Result<bool, PersistError> {
        self.yes_kept(op).map(|(yes, _)| yes)
    }

    /// What a Replay did, once durable.
    pub(super) fn replayed(&self, op: Op) -> Result<Replayed, PersistError> {
        match self.committer.submit(op)? {
            Done::Replayed(replayed) => Ok(replayed),
            _ => Err(malformed("the writer answered no Replay")),
        }
    }

    /// Each record its writer keeps of what it wrote, by its place, as it
    /// keeps it: what a test holds against the store
    /// (`super::super::commit::kept`).
    #[cfg(test)]
    pub(crate) fn writer_kept(&self) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        self.committer.kept()
    }

    /// A verdict, once durable, and its durability: what its batch worked
    /// for it (`Durable::worked`).
    pub(super) fn yes_kept(&self, op: Op) -> Result<(bool, Durable), PersistError> {
        let (done, durable) = self.committer.ahead(op)?;
        durable.wait()?;
        match done {
            Done::Yes(yes) => Ok((yes, durable)),
            _ => Err(malformed("the writer answered no verdict")),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use secret::{Held, KekName};
    use xcore::XmipJourneyId;

    use crate::fixture::{Hooked, Hooks, Memory};
    use crate::storage::{Embedded, XmipStorage};

    type Node = Embedded<Hooked<Memory>, Memory>;

    /// An embedded Storage node whose runtime database's syncs `hooks` steer.
    fn hooked() -> (Node, Arc<Hooks>) {
        let hooks = Arc::new(Hooks::default());
        let keys = Held::new(secret::fixture::Memory::default());
        let kek = KekName::new("storage").expect("a name");
        let runtime = Hooked::new(Memory::default(), &hooks);
        let node = Embedded::open(runtime, Memory::default(), Memory::default(), &keys, &kek);
        (node.expect("opened"), hooks)
    }

    const JOURNEY: XmipJourneyId = XmipJourneyId::new(0x0199_0000_0000_7000_8000_0000_0000_00a1);
    const LEASE: Duration = Duration::from_secs(30);

    fn holder() -> String {
        configure::fixture::test_cluster().node_scope(0)
    }

    #[test]
    fn a_claim_ahead_is_answered_while_its_sync_is_held_and_durable_once_it_is_not() {
        let (node, hooks) = hooked();
        hooks.hold_syncs();
        let (taken, durable) = node
            .claim_ahead(JOURNEY, &holder(), 7, LEASE)
            .expect("answered");
        let taken = taken.expect("taken");
        assert!(hooks.wait_held(Duration::from_secs(10)), "its sync is held");
        assert_eq!(durable.told(), None, "readable, not durable");
        // Asked again under its token: that claim, durable with it.
        let (again, repeated) = node
            .claim_ahead(JOURNEY, &holder(), 7, LEASE)
            .expect("answered");
        assert_eq!(again, Some(taken), "the claim it holds");
        assert_eq!(repeated.told(), None, "not durable before it");
        // Another holder finds it held, readable or not.
        let other = configure::fixture::test_cluster().node_scope(1);
        let (refused, _) = node.claim_ahead(JOURNEY, &other, 8, LEASE).expect("asked");
        assert_eq!(refused, None);
        hooks.release_syncs();
        durable.wait().expect("durable");
        repeated.wait().expect("durable with it");
        assert_eq!(durable.told(), Some(true));
    }

    #[test]
    fn a_claim_ahead_whose_sync_fails_is_never_durable() {
        let (node, hooks) = hooked();
        hooks.hold_syncs();
        let (taken, durable) = node
            .claim_ahead(JOURNEY, &holder(), 7, LEASE)
            .expect("answered");
        assert!(taken.is_some(), "taken, readable");
        assert!(hooks.wait_held(Duration::from_secs(10)), "its sync is held");
        hooks.fail_syncs(true);
        hooks.release_syncs();
        assert!(durable.wait().is_err(), "lost: never durable");
        assert_eq!(durable.told(), Some(false));
        let stopped = node.claim(JOURNEY, &holder(), 7, LEASE);
        assert!(stopped.is_err(), "the Storage node stopped (fail-stop)");
    }
}
