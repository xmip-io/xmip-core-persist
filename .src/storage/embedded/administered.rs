//! The administration database's operations over the embedded engines.

use codec::form::Form;
use debugger::{Change, Read, Standing};
use xcore::SecretName;

use super::super::operator_state::{SCOPE_PAUSE, SUBSCRIPTION_STATE};
use super::Embedded;
use crate::storage::{
    ActOutcome, ActRecord, AdministrationStorage, MemberRecord, ScopePauseRecord, SecretEntry,
    SecretRecord, SubscriptionStateRecord,
};
use crate::{Engine, PersistError};

impl<R: Engine + 'static, A: Engine> AdministrationStorage for Embedded<R, A> {
    fn write_scope_pause(&self, pause: &ScopePauseRecord) -> Result<(), PersistError> {
        self.administered(SCOPE_PAUSE, pause.pause, Some(pause.bytes()))
    }

    fn read_scope_pauses(&self, node: &str) -> Result<Vec<ScopePauseRecord>, PersistError> {
        self.scope_pauses(node)
    }

    fn remove_scope_pause(&self, pause: u128) -> Result<(), PersistError> {
        self.administered(SCOPE_PAUSE, pause, None)
    }

    fn write_subscription_state(
        &self,
        state: &SubscriptionStateRecord,
    ) -> Result<(), PersistError> {
        self.administered(SUBSCRIPTION_STATE, state.subscription, Some(state.bytes()))
    }

    fn read_subscription_state(
        &self,
        id: u128,
    ) -> Result<Option<SubscriptionStateRecord>, PersistError> {
        self.subscription_state(id)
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

    fn change_debugger(&self, change: &Change) -> Result<bool, PersistError> {
        self.debugger_changed(change)
    }

    fn read_debugger(&self, read: &Read) -> Result<Standing, PersistError> {
        self.debugger_read(read)
    }
}
