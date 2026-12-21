//! A store's index entries: the one engine key not hashed, so it sorts
//! (`EncryptedStore::apply_indexed`, `EncryptedStore::scan_index`). The
//! caller builds it from its values in the clear; its value, the
//! identifier of the record it finds, is sealed with its whole key as
//! associated data.

use super::viewed::Now;
use super::{EncryptedStore, IndexEntry, RecordChange};
use crate::{Engine, PersistError, Reads};
use xcore::spent::on_io;

/// What every index entry's engine key opens with, so the entries sort
/// together, apart from the records: a keyed hash begins with these seven
/// bytes once in 2^56, and is refused by its tag if a range ever meets one.
pub(super) const INDEX: &[u8] = b"\0index\0";

impl<E: Engine> EncryptedStore<E> {
    /// Every change of `changes` and every index entry of `entries` as one
    /// write through the engine's [`Engine::apply`], all or none, durable
    /// on return, so an index never disagrees with its records. An entry is
    /// its key after the index mark and the identifier of the record it
    /// finds, sealed with its whole key as associated data — or `None`,
    /// removing it.
    ///
    /// # Errors
    ///
    /// As [`EncryptedStore::apply`]; nothing is written then.
    pub fn apply_indexed(
        &self,
        changes: &[RecordChange<'_>],
        entries: &[IndexEntry],
    ) -> Result<(), PersistError> {
        let sealed = self.sealed(changes, entries)?;
        on_io(|| self.engine.apply_sealed(sealed, true))
    }

    /// As [`EncryptedStore::apply_indexed`], through the engine's
    /// [`Engine::apply_deferred`]: durable with the next write durable on
    /// return, or the next [`EncryptedStore::sync`], not on its own.
    ///
    /// # Errors
    ///
    /// As [`EncryptedStore::apply`]; nothing is written then.
    pub fn apply_indexed_deferred(
        &self,
        changes: &[RecordChange<'_>],
        entries: &[IndexEntry],
    ) -> Result<(), PersistError> {
        let sealed = self.sealed(changes, entries)?;
        on_io(|| self.engine.apply_sealed(sealed, false))
    }

    /// Consume the writer's rows in order. Only candidates for its cache
    /// survive sealing, and only a successful write returns them.
    pub(crate) fn apply_owned_deferred<'a>(
        &self,
        changes: Vec<RecordChange<'a>>,
        entries: Vec<IndexEntry>,
        keeps: impl Fn(&str) -> bool,
    ) -> Result<Vec<RecordChange<'a>>, PersistError> {
        self.alive()?;
        let mut sealed = super::Sealed::with_room(&changes, &entries);
        let mut pending = Vec::new();
        for change in changes {
            self.seal_change(&mut sealed, &change)?;
            if keeps(change.0) {
                pending.push(change);
            }
        }
        for entry in entries {
            self.seal_entry(&mut sealed, &entry)?;
        }
        on_io(|| self.engine.apply_sealed(sealed, false))?;
        Ok(pending)
    }

    /// The records the index entries from `first` to `last` find, both
    /// included, each key after the index mark, in their order — or the
    /// reverse — up to `most`: one range of the engine, each authenticated.
    ///
    /// # Errors
    ///
    /// [`PersistError::Refused`] when an entry fails its tag, and
    /// [`PersistError::Engine`] when the engine cannot read.
    pub fn scan_index(
        &self,
        first: &[u8],
        last: &[u8],
        most: usize,
        reverse: bool,
    ) -> Result<Vec<u128>, PersistError> {
        let entries = self.scan_index_keyed(first, last, most, reverse)?;
        Ok(entries.into_iter().map(|(_, record)| record).collect())
    }

    /// As [`EncryptedStore::scan_index`], each record with its entry's key
    /// after the index mark: the values the entry was kept by, in the
    /// clear, authenticated with it.
    ///
    /// # Errors
    ///
    /// As [`EncryptedStore::scan_index`].
    pub fn scan_index_keyed(
        &self,
        first: &[u8],
        last: &[u8],
        most: usize,
        reverse: bool,
    ) -> Result<Vec<(Vec<u8>, u128)>, PersistError> {
        self.scan_index_in(&Now(&self.engine), (first, last), most, reverse)
    }

    /// [`EncryptedStore::scan_index_keyed`] through `reads`.
    pub(super) fn scan_index_in(
        &self,
        reads: &dyn Reads,
        (first, last): (&[u8], &[u8]),
        most: usize,
        reverse: bool,
    ) -> Result<Vec<(Vec<u8>, u128)>, PersistError> {
        self.alive()?;
        let (first, last) = ([INDEX, first].concat(), [INDEX, last].concat());
        let entries = reads.scan(&first, &last, most, reverse)?;
        entries
            .into_iter()
            .map(|(mut key, stored)| {
                let record = self.opened(&key, &stored, &|| "index entry".to_string())?;
                let record = *record
                    .as_array::<16>()
                    .ok_or_else(|| PersistError::Refused {
                        scope: format!("{} index entry", self.engine.engine()),
                        reason: "not a record's identifier".to_string(),
                    })?;
                // The key after the index mark, moved down in its own room.
                key.drain(..INDEX.len().min(key.len()));
                Ok((key, u128::from_be_bytes(record)))
            })
            .collect()
    }
}
