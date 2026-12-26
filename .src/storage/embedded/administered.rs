//! The administration database's operations over the embedded engines.

use codec::form::Form;
use xcore::SecretName;

use super::Embedded;
use crate::storage::{
    ActOutcome, ActRecord, AdministrationKind, AdministrationRecord, AdministrationStorage,
    MemberRecord, SecretEntry, SecretRecord,
};
use crate::{Engine, PersistError};

impl<R: Engine + 'static, A: Engine> AdministrationStorage for Embedded<R, A> {
    fn write_administration(&self, record: &AdministrationRecord) -> Result<(), PersistError> {
        self.administered(record.kind, record.id, Some(record.bytes()))
    }

    fn read_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<Option<AdministrationRecord>, PersistError> {
        self.administration_record(kind, id)
    }

    fn remove_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<(), PersistError> {
        self.administered(kind, id, None)
    }

    fn write_secret(&self, secret: &SecretRecord) -> Result<(), PersistError> {
        self.secret_set(secret)
    }

    fn read_secret(&self, name: &SecretName) -> Result<Option<SecretRecord>, PersistError> {
        self.secret_read(name)
    }

    fn list_secrets(&self) -> Result<Vec<SecretEntry>, PersistError> {
        self.secret_list()
    }

    fn write_member(&self, member: &MemberRecord) -> Result<(), PersistError> {
        self.member_written(member)
    }

    fn read_members(&self) -> Result<Vec<MemberRecord>, PersistError> {
        self.members_now()
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord, PersistError> {
        self.act_asked(act)
    }

    fn decide_act(&self, act: u128, said: (ActOutcome, &str)) -> Result<ActRecord, PersistError> {
        self.act_decided(act, said)
    }

    fn read_acts(
        &self,
        node: &str,
        page: (u64, u32),
        open: bool,
    ) -> Result<Vec<ActRecord>, PersistError> {
        self.acts_read(node, page, open)
    }
}
