//! The embedded Storage node's `crossing` table
//! (`super::super::crossing`): what a node counted written straight to the
//! runtime database's engine with its index entries, unsynced, as a Stream
//! chunk is, durable with the writer's next batch; every record read by one
//! range of the index by node, in its order.

use super::super::crossing::{BY_NODE, CROSSING, CrossingRecord, ordered};
use super::super::row::Columned;
use super::Embedded;
use crate::{Engine, PersistError};

impl<R: Engine + 'static, A: Engine> Embedded<R, A> {
    /// Each of `crossings` written over the record of its key, with its
    /// index entries, as one unsynced write — none for none:
    /// `write_crossings`. Nothing is read first: the table's one index is on
    /// a column of its key, so a record written over another of its key has
    /// the entry it had, and none is taken out
    /// (`super::super::schema::searchable`).
    ///
    /// # Errors
    ///
    /// Where a record cannot be laid out or written; none is written then.
    pub(super) fn crossings_written(
        &self,
        crossings: &[CrossingRecord],
    ) -> Result<(), PersistError> {
        if crossings.is_empty() {
            return Ok(());
        }
        let mut changes = Vec::with_capacity(crossings.len());
        let mut entries = Vec::with_capacity(crossings.len());
        for crossing in crossings {
            let mut laid = crossing.clone();
            // Stamped at no time: Xmip Storage sets none of its values.
            let (bytes, made) = self.runtime_columns.laid(CROSSING, &mut laid, None, 0)?;
            changes.push((CROSSING, laid.id().to_be_bytes().to_vec(), Some(bytes)));
            entries.extend(made);
        }
        // Straight to the engine, unsynced and needing no condition: the
        // writer's next batch syncs it with whatever it writes.
        self.runtime.apply_indexed_deferred(&changes, &entries)
    }

    /// Every record, found by one range of the index by node and read by
    /// its key, in the order they are read in: `read_crossings`.
    ///
    /// # Errors
    ///
    /// Where the index or a record cannot be read, or one fails its tag.
    pub(super) fn crossings_read(&self) -> Result<Vec<CrossingRecord>, PersistError> {
        let every = (u32::MAX, false);
        let found = self
            .runtime_columns
            .find(&self.runtime, BY_NODE, &[], None, every)?;
        let mut crossings = Vec::with_capacity(found.len());
        for id in found {
            crossings.extend(self.read::<CrossingRecord>(CROSSING, &id.to_be_bytes())?);
        }
        ordered(&mut crossings);
        Ok(crossings)
    }
}

#[cfg(test)]
mod tests;
