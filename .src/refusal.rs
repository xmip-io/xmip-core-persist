//! What a store tells of each record it refuses: one that fails its
//! authentication tag is audited where it is found, whoever asked for it
//! (ADR-0063, *Consequences*). Who keeps the audit is not this crate's to
//! say: it is handed in ([`RefusalAudit`]).

use std::sync::{Arc, OnceLock};

use crate::PersistError;

/// Where a store says that it refused a record.
pub trait RefusalAudit: Send + Sync {
    /// The record `scope` names was refused, for `reason`: altered at rest,
    /// sealed under another key, or moved from another record's place.
    /// Called where the record was read, so it asks nothing of the store.
    fn refused(&self, scope: &str, reason: &str);
}

/// The audit a store was handed, once it was.
#[derive(Default)]
pub(crate) struct Refusals(OnceLock<Arc<dyn RefusalAudit>>);

impl Refusals {
    /// Every refusal from now on told to `audit`; the first one stands.
    pub(crate) fn told_to(&self, audit: Arc<dyn RefusalAudit>) {
        self.0.get_or_init(|| audit);
    }

    /// The refusal of the record `scope` names, audited.
    pub(crate) fn refused(&self, scope: String, reason: String) -> PersistError {
        if let Some(audit) = self.0.get() {
            audit.refused(&scope, &reason);
        }
        PersistError::Refused { scope, reason }
    }
}
