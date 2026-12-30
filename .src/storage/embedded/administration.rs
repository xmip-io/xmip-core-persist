//! The embedded Storage node's administration database: what must be
//! shared and kept over time, each table's records under its name, written
//! by one writer at a time in this process (`deployment-model.md`
//! section 7); and the two tables of what an operator changed on a node
//! (`super::super::operator_state`).
use codec::form::Form;
use xcore::lock::Locked;

use super::super::columns::Columns;
use super::super::operator_state::{
    SCOPE_PAUSE, SUBSCRIPTION_STATE, ScopePauseRecord, SubscriptionStateRecord,
};
use super::super::row::{self, Value};
use super::Embedded;
use crate::{EncryptedStore, Engine, PersistError, RecordChange};

/// The index a node's paused scopes are found by.
const PAUSED_ON: (&str, &str) = (SCOPE_PAUSE, "scope_pause_node");

impl<R: Engine + 'static, A: Engine> Embedded<R, A> {
    /// `changes` written to `store`, whose tables `columns` are, as one
    /// write, each searchable record stamped and its index entries with
    /// it; the caller holds the store's one lock, `administering` or
    /// `keeping`.
    pub(super) fn indexed(
        &self,
        (store, columns): (&EncryptedStore<A>, &Columns),
        changes: Vec<RecordChange<'_>>,
    ) -> Result<(), PersistError> {
        let now = row::nanos(self.clock.unix_timestamp_nanos());
        let (changes, entries) = columns.written(store, changes, now)?;
        store.apply_indexed(&changes, &entries)
    }

    /// The record `id` of `table` written as `bytes`, or removed where they
    /// are none, with its index entries, in one write.
    pub(super) fn administered(
        &self,
        table: &str,
        id: u128,
        bytes: Option<Vec<u8>>,
    ) -> Result<(), PersistError> {
        let _one = self.administering.locked();
        let tables = (&self.administration, &self.administration_columns);
        self.indexed(tables, vec![(table, id.to_be_bytes().to_vec(), bytes)])
    }

    /// The scopes paused on `node`, the first paused first:
    /// `read_scope_pauses`.
    pub(super) fn scope_pauses(&self, node: &str) -> Result<Vec<ScopePauseRecord>, PersistError> {
        let on = [Value::Text(node.to_string())];
        let every = (u32::MAX, false);
        let columns = &self.administration_columns;
        let found = columns.find(&self.administration, PAUSED_ON, &on, None, every)?;
        let mut paused = Vec::with_capacity(found.len());
        for pause in found {
            paused.extend(self.administration_record::<ScopePauseRecord>(SCOPE_PAUSE, pause)?);
        }
        paused.sort_by_key(|one| (one.paused_unix_nanos, one.pause));
        Ok(paused)
    }

    /// The standing of the Subscription `id`, or `None` where no operator
    /// set one: `read_subscription_state`.
    pub(super) fn subscription_state(
        &self,
        id: u128,
    ) -> Result<Option<SubscriptionStateRecord>, PersistError> {
        self.administration_record(SUBSCRIPTION_STATE, id)
    }

    /// The record `id` of `table`, or `None`.
    pub(super) fn administration_record<T: Form>(
        &self,
        table: &str,
        id: u128,
    ) -> Result<Option<T>, PersistError> {
        self.administration
            .get(table, &id.to_be_bytes())?
            .map(|bytes| T::from_bytes(&bytes))
            .transpose()
            .map_err(PersistError::from)
    }
}
