//! The administration database's operations, delegated to the current
//! primary as `delegated` does every other.

use xcore::SecretName;

use super::Delegated;
use crate::PersistError;
use crate::storage::{
    ActOutcome, ActRecord, AdministrationKind, AdministrationRecord, AdministrationStorage,
    MemberRecord, SecretEntry, SecretRecord,
};

type Result<T> = std::result::Result<T, PersistError>;

impl AdministrationStorage for Delegated {
    fn write_administration(&self, record: &AdministrationRecord) -> Result<()> {
        self.now()?.storage.write_administration(record)
    }

    fn read_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<Option<AdministrationRecord>> {
        self.now()?.storage.read_administration(kind, id)
    }

    fn remove_administration(&self, kind: AdministrationKind, id: u128) -> Result<()> {
        self.now()?.storage.remove_administration(kind, id)
    }

    fn write_secret(&self, secret: &SecretRecord) -> Result<()> {
        self.now()?.storage.write_secret(secret)
    }

    fn read_secret(&self, name: &SecretName) -> Result<Option<SecretRecord>> {
        self.now()?.storage.read_secret(name)
    }

    fn list_secrets(&self) -> Result<Vec<SecretEntry>> {
        self.now()?.storage.list_secrets()
    }

    fn write_member(&self, member: &MemberRecord) -> Result<()> {
        self.now()?.storage.write_member(member)
    }

    fn read_members(&self) -> Result<Vec<MemberRecord>> {
        self.now()?.storage.read_members()
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord> {
        self.now()?.storage.ask_act(act)
    }

    fn decide_act(&self, act: u128, decided: (ActOutcome, &str)) -> Result<ActRecord> {
        self.now()?.storage.decide_act(act, decided)
    }

    fn read_acts(&self, node: &str, page: (u64, u32), open: bool) -> Result<Vec<ActRecord>> {
        self.now()?.storage.read_acts(node, page, open)
    }
}
