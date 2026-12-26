//! The administration database's operations, each asked of a Storage node.

use xcore::SecretName;

use super::super::wire::Request;
use super::StorageClient;
use super::expected::{acts, administration, done, kept_act, members, secret, secrets};
use crate::PersistError;
use crate::storage::{
    ActOutcome, ActRecord, AdministrationKind, AdministrationRecord, AdministrationStorage,
    MemberRecord, SecretEntry, SecretRecord,
};

type Result<T> = std::result::Result<T, PersistError>;

impl AdministrationStorage for StorageClient {
    fn write_administration(&self, record: &AdministrationRecord) -> Result<()> {
        self.request(&Request::WriteAdministration(record.clone()), done)
    }

    fn read_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<Option<AdministrationRecord>> {
        self.request(&Request::ReadAdministration(kind, id), administration)
    }

    fn remove_administration(&self, kind: AdministrationKind, id: u128) -> Result<()> {
        self.request(&Request::RemoveAdministration(kind, id), done)
    }

    fn write_secret(&self, secret: &SecretRecord) -> Result<()> {
        let asked = Request::WriteSecret(Box::new(secret.clone()));
        self.request(&asked, done)
    }

    fn read_secret(&self, name: &SecretName) -> Result<Option<SecretRecord>> {
        self.request(&Request::ReadSecret(name.clone()), secret)
    }

    fn list_secrets(&self) -> Result<Vec<SecretEntry>> {
        self.request(&Request::ListSecrets, secrets)
    }

    fn write_member(&self, member: &MemberRecord) -> Result<()> {
        let asked = Request::WriteMember(Box::new(member.clone()));
        self.request(&asked, done)
    }

    fn read_members(&self) -> Result<Vec<MemberRecord>> {
        self.request(&Request::ReadMembers, members)
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord> {
        self.request(&Request::AskAct(Box::new(act.clone())), kept_act)
    }

    fn decide_act(&self, act: u128, said: (ActOutcome, &str)) -> Result<ActRecord> {
        let asked = Request::DecideAct(act, said.0, said.1.to_string());
        self.request(&asked, kept_act)
    }

    fn read_acts(
        &self,
        node: &str,
        (after, most): (u64, u32),
        open: bool,
    ) -> Result<Vec<ActRecord>> {
        let asked = Request::ReadActs(node.to_string(), after, most, open);
        self.request(&asked, acts)
    }
}
