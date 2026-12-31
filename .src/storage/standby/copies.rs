//! Every write a Storage node's databases take, numbered in the order its
//! engines took it and kept for its standbys, each database on its own:
//! what a primary hands on, and what a standby took from it.
//!
//! A write is numbered and kept under the same lock as it is written, so
//! the numbers are the engine's own order: the writer's batches, a
//! Stream's chunks and the audit keeper's moves interleave as they were
//! written, and a standby that writes them in that order holds what the
//! primary held. What is kept is the engine's change — a keyed hash and a
//! sealed record — so a standby keeping the same data key holds the same
//! records without opening one (`super`). A store's own keys, its data key
//! among them, are never copied ([`OWN`]).
//!
//! **A write is handed to a standby only once it is synced.** Each
//! database keeps how far its writes are on disk — every write numbered
//! before a sync began once the sync returns, every write before a write
//! durable on return once that returns — and [`Copies::since`] hands on
//! nothing past it: a standby never holds a write its primary could still
//! lose, as it would, promoted, over one its primary's process took with it.

mod handing;

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use xcore::lock::Locked;

use xcore::wake::Revision;

use super::position::position;
use super::replay::{Replay, Stored, Window};
use crate::encrypted_store::OWN;
use crate::{Change, Engine, PersistError, borrowed};

/// The databases a Storage node keeps, in every list here: the runtime,
/// the administration and the audit database.
pub const DATABASES: usize = 3;

/// One write as kept: its number, and its changes.
pub(super) type Copy = (u64, Arc<[Change]>);

/// One database's writes as kept, oldest first.
#[derive(Default)]
struct Kept {
    /// The number the next write takes.
    next: u64,
    /// The number of the first write not known to be on disk: every write
    /// before it is synced, and may be handed on.
    synced: u64,
    window: Window,
}

/// Where one database's writes stand, as its last write left them, read
/// without its lock: a write holds the lock until its engine synced it, tens
/// of milliseconds for a page of audit records, and whoever ships another
/// database or only says where this one stands waits for none of it (open
/// problem 719).
#[derive(Debug, Default)]
struct Stands {
    next: AtomicU64,
    synced: AtomicU64,
}

impl Kept {
    fn keep(&mut self, database: usize, write: Stored, most: usize) {
        self.window.push(database, self.next, write, most);
        self.next += 1;
    }
}

/// Why a standby cannot take its primary's writes on from where it is.
#[derive(Debug, PartialEq, Eq)]
pub enum Behind {
    /// It follows another history: it was copied from another primary, or
    /// from this one before it started again.
    Another,
    /// What it lacks is no longer kept here.
    Past,
}

/// A Storage node's writes, numbered and kept.
pub struct Copies {
    /// The history the numbers count: the same on a primary and on every
    /// standby following it, new when a node starts one of its own.
    history: Mutex<u128>,
    kept: [Mutex<Kept>; DATABASES],
    /// Where each stands ([`Stands`]), moved under its lock.
    stands: [Stands; DATABASES],
    /// The rolling budget per database. A whole copy also keeps the
    /// writes it still needs on disk until it reaches live replay.
    pub(super) most: usize,
    /// How many writes were kept, all databases together: what a standby's
    /// shipping waits on.
    told: Revision,
    /// Set once its Storage node's stop takes no write more ([`Copies::close`]).
    closed: AtomicBool,
    pub(super) witness: std::sync::OnceLock<super::witness::Witness>,
}

impl fmt::Debug for Copies {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Copies")
            .field("most", &self.most)
            .field("told", &self.told)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

impl Copies {
    /// A history `history` whose next write in each database is `next`,
    /// keeping up to `most` bytes of each database's writes.
    #[must_use]
    pub fn new(history: u128, next: [u64; DATABASES], most: usize) -> Self {
        Self {
            history: Mutex::new(history),
            kept: next.map(|next| {
                Mutex::new(Kept {
                    next,
                    synced: next,
                    ..Kept::default()
                })
            }),
            stands: next.map(|next| Stands {
                next: next.into(),
                synced: next.into(),
            }),
            most,
            told: Revision::new(),
            closed: AtomicBool::new(false),
            witness: std::sync::OnceLock::new(),
        }
    }

    /// No write taken from now on, each refused under its database's lock:
    /// a stop whose bound an operation outlasted, so nothing that operation
    /// writes after it is acknowledged that the node's standbys were not
    /// handed (open problem 136).
    pub(super) fn close(&self) {
        for database in 0..DATABASES {
            let _kept = self.kept(database);
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    fn kept(&self, database: usize) -> MutexGuard<'_, Kept> {
        self.kept[database].locked()
    }

    /// Where `database` stands said, as `kept`, still locked, has it.
    fn stand(&self, database: usize, kept: &Kept) {
        let stands = &self.stands[database];
        stands.next.store(kept.next, Ordering::SeqCst);
        stands.synced.store(kept.synced, Ordering::SeqCst);
    }

    /// The number the next write of each database takes, one under way in
    /// any not waited for: what is said of the node. [`Copies::next`] waits.
    pub(super) fn standing(&self) -> [u64; DATABASES] {
        self.stands
            .each_ref()
            .map(|stands| stands.next.load(Ordering::SeqCst))
    }

    /// The history the numbers count.
    #[must_use]
    pub fn history(&self) -> u128 {
        *self.history.locked()
    }

    /// The number the next write of each database takes.
    #[must_use]
    pub fn next(&self) -> [u64; DATABASES] {
        [0, 1, 2].map(|database| self.kept(database).next)
    }

    /// Start `history` afresh at `next`, keeping nothing: a standby copied
    /// whole from its primary.
    pub fn restart(&self, history: u128, next: [u64; DATABASES]) {
        let mut kept: Vec<MutexGuard<'_, Kept>> = (0..DATABASES).map(|d| self.kept(d)).collect();
        *self.history.locked() = history;
        for (database, (kept, next)) in kept.iter_mut().zip(next).enumerate() {
            **kept = Kept {
                next,
                synced: next,
                ..Kept::default()
            };
            self.stand(database, kept);
        }
    }

    fn tell(&self) {
        self.told.raise();
    }

    /// `write` done to `database`, and where it wrote, the changes
    /// `changes` makes kept under the next number — both under the
    /// database's lock, so the numbers are the order the engine took them.
    /// A write `durable` on return makes every write before it synced.
    ///
    /// # Errors
    ///
    /// The write's own; nothing is kept then. Where its Storage node's stop
    /// takes no write more, nothing is written.
    pub(crate) fn written(
        &self,
        (database, durable): (usize, bool),
        write: impl FnOnce() -> Result<bool, PersistError>,
        changes: impl FnOnce() -> Vec<Change>,
    ) -> Result<bool, PersistError> {
        self.commit(database, durable, |_| {
            if !write()? {
                return Ok(None);
            }
            let mut rows = changes();
            rows.retain(|(key, _)| !key.starts_with(OWN));
            Ok(Some(Stored::Memory(Replay::Rows(rows.into()))))
        })
    }

    // Keep the write and its number together. A failed write never
    // enters the replay window. None means a conditional write declined.
    pub(super) fn commit(
        &self,
        database: usize,
        durable: bool,
        write: impl FnOnce(u64) -> Result<Option<Stored>, PersistError>,
    ) -> Result<bool, PersistError> {
        let epoch = self.active_epoch();
        let mut kept = self.kept(database);
        self.confirm(epoch, None)?;
        if self.closed.load(Ordering::SeqCst) {
            return Err(PersistError::Standby {
                reason: "this Storage node is stopping: it takes no write more".to_string(),
            });
        }
        let Some(changes) = write(kept.next)? else {
            return Ok(false);
        };
        if !matches!(&changes, Stored::Memory(write) if write.len() == 0) {
            kept.keep(database, changes, self.most);
        }
        let target = kept.next;
        let advanced = durable && kept.synced < kept.next;
        if durable {
            kept.synced = kept.next;
        }
        self.stand(database, &kept);
        drop(kept);
        if advanced {
            self.tell();
        }
        // One durable with a later sync is confirmed with it.
        if durable {
            self.received(epoch, (database, target))?;
        }
        Ok(true)
    }

    /// The standby's receipt of every write of a database before the number
    /// given with it waited for, where a witness governs the pair in `epoch`.
    ///
    /// # Errors
    ///
    /// [`PersistError::Unconfirmed`]: on this disk, and nobody knows whether
    /// on the other.
    pub(super) fn received(
        &self,
        epoch: Option<u64>,
        before: (usize, u64),
    ) -> Result<(), PersistError> {
        self.confirm(epoch, Some(before))
            .map_err(|error| PersistError::Unconfirmed {
                reason: error.to_string(),
            })
    }

    /// `engine`, the database at `database`, synced: every write numbered
    /// before the sync began may then be handed to a standby. The number the
    /// next write took as it began, which the standby has not confirmed yet
    /// ([`Copies::received`]).
    ///
    /// # Errors
    ///
    /// The sync's own; nothing more is handed on then.
    pub(crate) fn sync(&self, database: usize, engine: &dyn Engine) -> Result<u64, PersistError> {
        let upto = self.kept(database).next;
        xcore::spent::on_sync(|| engine.sync())?;
        let mut kept = self.kept(database);
        let was = kept.synced;
        kept.synced = was.max(upto.min(kept.next));
        let advanced = kept.synced > was;
        self.stand(database, &kept);
        drop(kept);
        if advanced {
            self.tell();
        }
        Ok(upto)
    }

    /// Whether every write of `database` numbered so far is synced, so may
    /// be handed on.
    pub(crate) fn all_synced(&self, database: usize) -> bool {
        let kept = self.kept(database);
        kept.synced >= kept.next
    }

    /// The write `number` of `database`, its primary's, written to `engine`
    /// with the position it reaches in the same batch, and kept under its
    /// number — a standby's copy, in order.
    ///
    /// # Errors
    ///
    /// Where `number` is not the next this database takes, or the engine
    /// refuses; nothing is written then.
    pub(crate) fn copied(
        &self,
        engine: &dyn Engine,
        (database, number): (usize, u64),
        changes: Arc<[Change]>,
    ) -> Result<(), PersistError> {
        let mut kept = self.kept(database);
        if number != kept.next || number == u64::MAX {
            return Err(PersistError::Failed {
                reason: format!(
                    "a copy numbered {number} where the next is {}: one was lost on the way",
                    kept.next
                ),
            });
        }
        let (key, value) = position(self.history(), number + 1);
        let mut batch = borrowed(&changes);
        batch.push((&key, value.as_deref()));
        engine.apply_deferred(&batch)?;
        kept.keep(database, Stored::Memory(Replay::Rows(changes)), self.most);
        self.stand(database, &kept);
        drop(kept);
        self.tell();
        Ok(())
    }

    /// A paged copy cannot be forwarded from an incomplete memory log.
    /// Record the synced position and make older followers bootstrap instead.
    pub(super) fn finish_pages(
        &self,
        engine: &dyn Engine,
        database: usize,
        number: u64,
    ) -> Result<(), PersistError> {
        let mut kept = self.kept(database);
        if kept.next != number || number == u64::MAX {
            return Err(PersistError::Failed {
                reason: "replica write out of order".into(),
            });
        }
        let (key, value) = position(self.history(), number + 1);
        engine.apply(&[(&key, value.as_deref())])?;
        kept.window = Window::default();
        kept.next = number + 1;
        kept.synced = kept.next;
        self.stand(database, &kept);
        drop(kept);
        self.tell();
        Ok(())
    }

    /// How many writes were kept so far, all databases together.
    #[must_use]
    pub fn count(&self) -> u64 {
        self.told.now()
    }

    /// Wait until a write is kept after the `seen`-th, or `most` passed.
    pub fn wait(&self, seen: u64, most: Duration) {
        self.told.wait(seen, most);
    }

    /// Every [`Copies::wait`] woken now: its Storage node stops, and hands
    /// its standbys what it wrote without waiting out a beat first.
    pub(super) fn wake(&self) {
        self.tell();
    }
}

#[cfg(test)]
mod tests;
