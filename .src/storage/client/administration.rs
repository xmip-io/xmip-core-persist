//! The administration database's operations, each asked of a Storage node.

use debugger::{Change, Read, Standing};
use xcore::SecretName;

use super::super::wire::Request;
use super::StorageClient;
use super::expected::{
    acts, debugging, done, kept_act, members, scope_pauses, secret, secrets, subscription_state,
    yes,
};
use crate::PersistError;
use crate::storage::{
    ActOutcome, ActRecord, AdministrationStorage, MemberRecord, ScopePauseRecord, SecretEntry,
    SecretRecord, SubscriptionStateRecord,
};

type Result<T> = std::result::Result<T, PersistError>;

impl AdministrationStorage for StorageClient {
    fn write_scope_pause(&self, pause: &ScopePauseRecord) -> Result<()> {
        self.request(&Request::WriteScopePause(pause.clone()), done)
    }

    fn read_scope_pauses(&self, node: &str) -> Result<Vec<ScopePauseRecord>> {
        self.request(&Request::ReadScopePauses(node.to_string()), scope_pauses)
    }

    fn remove_scope_pause(&self, pause: u128) -> Result<()> {
        self.request(&Request::RemoveScopePause(pause), done)
    }

    fn write_subscription_state(&self, state: &SubscriptionStateRecord) -> Result<()> {
        self.request(&Request::WriteSubscriptionState(state.clone()), done)
    }

    fn read_subscription_state(&self, id: u128) -> Result<Option<SubscriptionStateRecord>> {
        self.request(&Request::ReadSubscriptionState(id), subscription_state)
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

    fn change_debugger(&self, change: &Change) -> Result<bool> {
        self.request(&Request::ChangeDebugger(Box::new(change.clone())), yes)
    }

    fn read_debugger(&self, read: &Read) -> Result<Standing> {
        self.request(&Request::ReadDebugger(*read), debugging)
    }
}
