//! The administration database's operations, delegated to the current
//! primary as `delegated` does every other.

use debugger::{Change, Read, Standing};
use xcore::SecretName;

use super::Delegated;
use crate::PersistError;
use crate::storage::{
    ActOutcome, ActRecord, AdministrationStorage, MemberRecord, ScopePauseRecord, SecretEntry,
    SecretRecord, SubscriptionStateRecord,
};

type Result<T> = std::result::Result<T, PersistError>;

impl AdministrationStorage for Delegated {
    fn write_scope_pause(&self, pause: &ScopePauseRecord) -> Result<()> {
        self.now()?.storage.write_scope_pause(pause)
    }

    fn read_scope_pauses(&self, node: &str) -> Result<Vec<ScopePauseRecord>> {
        self.now()?.storage.read_scope_pauses(node)
    }

    fn remove_scope_pause(&self, pause: u128) -> Result<()> {
        self.now()?.storage.remove_scope_pause(pause)
    }

    fn write_subscription_state(&self, state: &SubscriptionStateRecord) -> Result<()> {
        self.now()?.storage.write_subscription_state(state)
    }

    fn read_subscription_state(&self, id: u128) -> Result<Option<SubscriptionStateRecord>> {
        self.now()?.storage.read_subscription_state(id)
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

    fn change_debugger(&self, change: &Change) -> Result<bool> {
        self.now()?.storage.change_debugger(change)
    }

    fn read_debugger(&self, read: &Read) -> Result<Standing> {
        self.now()?.storage.read_debugger(read)
    }
}
