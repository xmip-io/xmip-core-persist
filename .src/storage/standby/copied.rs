//! A Storage node's database as its standbys copy it (`super::copies`):
//! an engine whose every write is numbered and kept as it is written, under
//! the database's own lock, so the numbers are the engine's own order.

use std::fmt;
use std::sync::Arc;

use super::copies::Copies;
use super::replay::{Replay, Spill, Stored};
use crate::{BorrowedChange, Change, Engine, Entry, PersistError, owned};

/// An engine whose every write is numbered and kept in `copies` as it is
/// written: a Storage node's database as its standbys copy it.
pub struct Copied<E> {
    engine: E,
    database: usize,
    copies: Arc<Copies>,
}

impl<E: Engine> fmt::Debug for Copied<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Copied")
            .field("engine", &self.engine.engine())
            .field("database", &self.database)
            .finish_non_exhaustive()
    }
}

impl<E: Engine> Copied<E> {
    /// `engine`, the database at `database` of [`DATABASES`](super::DATABASES), kept in
    /// `copies`.
    pub fn new(engine: E, database: usize, copies: Arc<Copies>) -> Self {
        Self {
            engine,
            database,
            copies,
        }
    }

    /// `write`, durable on return or not, numbered and kept.
    fn written(
        &self,
        durable: bool,
        write: impl FnOnce() -> Result<bool, PersistError>,
        changes: impl FnOnce() -> Vec<Change>,
    ) -> Result<bool, PersistError> {
        self.copies
            .written((self.database, durable), write, changes)
    }
}

impl<E: Engine> Engine for Copied<E> {
    fn engine(&self) -> &'static str {
        self.engine.engine()
    }

    fn read(&self, key: &[u8]) -> Result<Option<Vec<u8>>, PersistError> {
        self.engine.read(key)
    }

    fn write(&self, key: &[u8], value: &[u8]) -> Result<(), PersistError> {
        let write = || self.engine.write(key, value).map(|()| true);
        self.written(true, write, || vec![(key.to_vec(), Some(value.to_vec()))])
            .map(drop)
    }

    fn write_new(&self, key: &[u8], value: &[u8]) -> Result<bool, PersistError> {
        let write = || self.engine.write_new(key, value);
        self.written(true, write, || vec![(key.to_vec(), Some(value.to_vec()))])
    }

    fn remove(&self, key: &[u8]) -> Result<(), PersistError> {
        let write = || self.engine.remove(key).map(|()| true);
        self.written(true, write, || vec![(key.to_vec(), None)])
            .map(drop)
    }

    fn apply(&self, batch: &[BorrowedChange<'_>]) -> Result<(), PersistError> {
        let write = || self.engine.apply(batch).map(|()| true);
        self.written(true, write, || owned(batch)).map(drop)
    }

    fn apply_deferred(&self, batch: &[BorrowedChange<'_>]) -> Result<(), PersistError> {
        let write = || self.engine.apply_deferred(batch).map(|()| true);
        self.written(false, write, || owned(batch)).map(drop)
    }

    fn sealed_limit(&self) -> usize {
        self.copies.most
    }

    fn apply_pages(
        &self,
        count: usize,
        source: &mut crate::PageSource<'_>,
        durable: bool,
    ) -> Result<(), PersistError> {
        self.copies
            .commit(self.database, durable, |number| {
                let database = u8::try_from(self.database)
                    .map_err(|error| PersistError::engine("replica", error))?;
                let file = Spill::stream((database, number), count, source, |feed| {
                    self.engine.apply_pages(count, feed, durable)
                })?;
                Ok(Some(Stored::File(Arc::new(file))))
            })
            .map(drop)
    }

    fn apply_sealed(&self, mut batch: crate::Sealed, durable: bool) -> Result<(), PersistError> {
        self.copies
            .commit(self.database, durable, |_| {
                batch.apply_to(&self.engine, durable)?;
                batch.exclude_private();
                Ok(Some(Stored::Memory(Replay::Packed(Arc::new(batch)))))
            })
            .map(drop)
    }

    /// Its own disk's, and with a witness its standby's: a write is durable
    /// once both have it. Whoever waits for that waits here, on the sync's
    /// thread, and never the one writer: from 2026-12-22 to 2026-12-31 every
    /// write waited both disks out before the next was decided (open problem
    /// 742).
    fn sync(&self) -> Result<(), PersistError> {
        let epoch = self.copies.active_epoch();
        let next = self.copies.sync(self.database, &self.engine)?;
        self.copies.received(epoch, (self.database, next))
    }

    fn scan(
        &self,
        first: &[u8],
        last: &[u8],
        most: usize,
        reverse: bool,
    ) -> Result<Vec<Entry>, PersistError> {
        self.engine.scan(first, last, most, reverse)
    }

    fn scan_keys(
        &self,
        first: &[u8],
        last: &[u8],
        most: usize,
    ) -> Result<Vec<Vec<u8>>, PersistError> {
        self.engine.scan_keys(first, last, most)
    }

    fn copy_page(
        &self,
        first: &[u8],
        last: &[u8],
        most: usize,
        target: usize,
    ) -> Result<Vec<Entry>, PersistError> {
        self.engine.copy_page(first, last, most, target)
    }

    fn view(&self) -> Result<Box<dyn crate::Reads + '_>, PersistError> {
        self.engine.view()
    }
}
