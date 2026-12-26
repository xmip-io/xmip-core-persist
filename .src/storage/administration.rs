//! The administration database's operations: what the nodes share and keep
//! over time — administration records, secrets, the membership and the acts
//! operators ask — never configuration (`deployment-model.md` section 7).

use xcore::SecretName;

use super::{
    ActOutcome, ActRecord, AdministrationKind, AdministrationRecord, MemberRecord, SecretEntry,
    SecretRecord,
};
use crate::PersistError;

/// The part of [`XmipStorage`](super::XmipStorage) that the administration
/// database answers, under the same terms: every error a [`PersistError`],
/// every time Xmip Storage's own.
pub trait AdministrationStorage: Send + Sync {
    /// Write an administration record, replacing the last of its kind and
    /// identifier.
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn write_administration(&self, record: &AdministrationRecord) -> Result<(), PersistError>;

    /// An administration record, or `None`.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<Option<AdministrationRecord>, PersistError>;

    /// An administration record gone. Removing what is absent is not an
    /// error.
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn remove_administration(&self, kind: AdministrationKind, id: u128)
    -> Result<(), PersistError>;

    /// Set a secret, replacing the one of its name, which keeps the
    /// identifier it had; its time is Xmip Storage's to set (`secret`).
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn write_secret(&self, secret: &SecretRecord) -> Result<(), PersistError>;

    /// The secret `name` with its value, or `None`: for the node that
    /// presents it, never for a surface.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_secret(&self, name: &SecretName) -> Result<Option<SecretRecord>, PersistError>;

    /// Every secret kept, by name, without its value.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn list_secrets(&self) -> Result<Vec<SecretEntry>, PersistError>;

    /// Write a node's row of the `membership` table, keyed by its process.
    /// A process with no row registers: its row written as its node's
    /// latest, the row of its node before it no longer the latest, in one
    /// write. A process with a row updates that row alone, whether it is
    /// its node's latest kept and no other row touched, so an earlier
    /// start's stop never takes its successor's place. When it started, and
    /// where the row says it stopped when it did, are Xmip Storage's to set
    /// (`membership`). Every waiter on the table is told
    /// ([`Watched::Membership`](super::Watched::Membership)).
    ///
    /// # Errors
    ///
    /// When it cannot be read or written; and, nothing written, where the
    /// process's row names another node.
    fn write_member(&self, member: &MemberRecord) -> Result<(), PersistError>;

    /// The members now: each node's latest row, by its node, running or
    /// stopped in order.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_members(&self) -> Result<Vec<MemberRecord>, PersistError>;

    /// Ask an operator's act of the node `act` names: written asked to the
    /// `operator_act` table with who asked, how the door proved them, the
    /// role it judged them by, the relay and the door, at the next place
    /// among the acts asked of that node and when, both Xmip Storage's to
    /// set; and every node waiting on the acts asked of it told at once
    /// ([`Watched::Acts`](super::Watched::Acts)). The act as written. Asked again by its
    /// identifier after a lost answer, it writes nothing and answers the
    /// act as kept (`act`).
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord, PersistError>;

    /// Decide the act `act` — taken, refused or failed, with its node's
    /// sentence — as a conditional write that takes effect only where it is
    /// still asked, so an act is decided once; every waiter on it told
    /// ([`Watched::Act`](super::Watched::Act)). The act as it stands: decided by this write, or
    /// as it was decided before.
    ///
    /// # Errors
    ///
    /// When it was never asked, the decision is asked, or it cannot be read
    /// or written.
    fn decide_act(&self, act: u128, decided: (ActOutcome, &str))
    -> Result<ActRecord, PersistError>;

    /// Up to `most` of the acts asked of the node at `node` after the place
    /// `after`, oldest first: every one, or, where `open` says, only those
    /// still asked, found in an index that holds those alone.
    ///
    /// # Errors
    ///
    /// When they cannot be read, or one fails its tag.
    fn read_acts(
        &self,
        node: &str,
        page: (u64, u32),
        open: bool,
    ) -> Result<Vec<ActRecord>, PersistError>;
}
