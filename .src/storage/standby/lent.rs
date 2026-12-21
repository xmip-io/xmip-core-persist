//! One operation's loan of a primary, or an unguarded client connection.
use crate::{PersistError, storage::XmipStorage};
use std::fmt;
use std::sync::Arc;

/// What answers now, or why nothing does.
pub type Now = Box<dyn Fn() -> Result<Lent, PersistError> + Send + Sync>;

/// What answers one operation, and what is held while it does: a primary
/// stopping waits for every operation it lent itself to before it hands on
/// its last writes (`StorageNode::stop`).
pub struct Lent {
    pub storage: Arc<dyn XmipStorage>,
    pub held: Option<Box<dyn Send>>,
}

impl Lent {
    /// `storage`, holding nothing while it answers.
    #[must_use]
    pub fn free(storage: Arc<dyn XmipStorage>) -> Self {
        Self {
            storage,
            held: None,
        }
    }
}

impl fmt::Debug for Lent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lent")
            .field("held", &self.held.is_some())
            .finish_non_exhaustive()
    }
}

/// Xmip Storage asked of what [`Now`] says answers, operation by operation.
pub struct Delegated(pub Now);

impl fmt::Debug for Delegated {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Delegated").finish_non_exhaustive()
    }
}

impl Delegated {
    pub(super) fn now(&self) -> Result<Lent, PersistError> {
        (self.0)()
    }
}
