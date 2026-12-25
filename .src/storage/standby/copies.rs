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

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use xcore::lock::Locked;

use xcore::wake::Revision;

use super::position::position;
use super::replay::{CatchUp, Replay, Stored, Window};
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
        for (kept, next) in kept.iter_mut().zip(next) {
            **kept = Kept {
                next,
                synced: next,
                ..Kept::default()
            };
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
        drop(kept);
        if advanced {
            self.tell();
        }
        self.confirm(epoch, Some((database, target)))
            .map_err(|error| PersistError::Unconfirmed {
                reason: error.to_string(),
            })?;
        Ok(true)
    }

    /// `engine`, the database at `database`, synced: every write numbered
    /// before the sync began may then be handed to a standby.
    ///
    /// # Errors
    ///
    /// The sync's own; nothing more is handed on then.
    pub(crate) fn sync(&self, database: usize, engine: &dyn Engine) -> Result<(), PersistError> {
        let upto = self.kept(database).next;
        xcore::spent::on_sync(|| engine.sync())?;
        let mut kept = self.kept(database);
        let was = kept.synced;
        kept.synced = was.max(upto.min(kept.next));
        let advanced = kept.synced > was;
        drop(kept);
        if advanced {
            self.tell();
        }
        Ok(())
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
        if number != kept.next {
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
        drop(kept);
        self.tell();
        Ok(())
    }

    /// The writes of `database` from the number `from` on that are synced,
    /// up to `most` bytes but at least one where there is one.
    ///
    /// # Errors
    ///
    /// [`Behind::Past`] where what follows `from` is no longer kept.
    pub fn since(&self, database: usize, from: u64, most: usize) -> Result<Vec<Copy>, Behind> {
        let writes = self.replay(database, from, most)?;
        writes
            .into_iter()
            .map(|(number, write)| Ok((number, write.rows()?)))
            .collect()
    }

    /// Register the starting position before reading the first page.
    pub(super) fn protect(&self, database: usize) -> (u64, CatchUp) {
        let mut kept = self.kept(database);
        let next = kept.next;
        (next, kept.window.protect(next))
    }

    pub(super) fn shipping(
        &self,
        database: usize,
        from: u64,
        guard: &mut Option<CatchUp>,
    ) -> Result<Vec<(u64, Stored)>, Behind> {
        let kept = self.kept(database);
        kept.window.shipping(guard, from, kept.synced, kept.next)
    }

    pub(super) fn replay(
        &self,
        database: usize,
        from: u64,
        most: usize,
    ) -> Result<Vec<(u64, Stored)>, Behind> {
        let kept = self.kept(database);
        kept.window.take(from, kept.synced, most)
    }

    /// Whether a standby of `history` whose next writes are `next` can take
    /// this node's writes on from there.
    ///
    /// # Errors
    ///
    /// Why not, where it cannot.
    pub fn follows(&self, history: u128, next: [u64; DATABASES]) -> Result<(), Behind> {
        if history != self.history() {
            return Err(Behind::Another);
        }
        for (database, from) in next.into_iter().enumerate() {
            // The first write kept, and the number the next takes.
            let (first, last) = {
                let kept = self.kept(database);
                let first = kept.window.first().unwrap_or(kept.next);
                (first, kept.next)
            };
            if from > last {
                return Err(Behind::Another);
            }
            if from < first {
                return Err(Behind::Past);
            }
        }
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
mod tests {
    use super::super::copied::Copied;
    use super::super::position::positioned;
    use super::*;
    use crate::fixture::Memory;

    #[test]
    fn writes_are_numbered_in_the_order_written_and_a_store_s_own_keys_stay_home() {
        let copies = Arc::new(Copies::new(7, [1, 1, 1], 1 << 20));
        let engine = Copied::new(Memory::default(), 0, Arc::clone(&copies));
        engine.write(b"a", b"1").expect("written");
        assert!(
            engine
                .write_new(&[OWN, b"key"].concat(), b"k")
                .expect("new")
        );
        assert!(!engine.write_new(b"a", b"2").expect("taken"));
        engine
            .apply_deferred(&[(b"b", Some(b"2"))])
            .expect("applied");
        engine.remove(b"a").expect("removed");

        let kept = copies.since(0, 1, usize::MAX).expect("kept");
        let numbers: Vec<u64> = kept.iter().map(|(number, _)| *number).collect();
        assert_eq!(numbers, [1, 2, 3]);
        assert_eq!(kept[2].1.as_ref(), [(b"a".to_vec(), None)]);
        assert_eq!(copies.next(), [4, 1, 1]);
        assert_eq!(copies.since(0, 4, usize::MAX), Ok(Vec::new()));
    }

    #[test]
    fn no_write_is_handed_to_a_standby_before_it_is_synced() {
        let hooks = Arc::new(crate::fixture::Hooks::default());
        let copies = Arc::new(Copies::new(5, [1, 1, 1], 1 << 20));
        let beneath = crate::fixture::Hooked::new(Memory::default(), &hooks);
        let engine = Copied::new(beneath, 0, Arc::clone(&copies));
        let numbers = |from| -> Vec<u64> {
            let kept = copies.since(0, from, usize::MAX).expect("kept");
            kept.iter().map(|(number, _)| *number).collect()
        };
        let change = |key: &'static [u8]| [(key, Some(b"v".as_slice()))];
        engine.apply_deferred(&change(b"a")).expect("written");
        engine.apply_deferred(&change(b"b")).expect("written");
        assert_eq!(numbers(1), [0_u64; 0], "nothing unsynced is handed on");
        hooks.fail_syncs(true);
        assert!(engine.sync().is_err(), "a sync that fails");
        assert_eq!(numbers(1), [0_u64; 0], "nor after a sync that failed");
        hooks.fail_syncs(false);
        let seen = copies.count();
        engine.sync().expect("synced");
        assert!(copies.count() > seen, "a standby's shipping is told");
        assert_eq!(numbers(1), [1, 2]);
        engine.apply_deferred(&change(b"c")).expect("written");
        assert_eq!(numbers(3), [0_u64; 0]);
        engine.write(b"d", b"v").expect("written, durable");
        assert_eq!(
            numbers(3),
            [3, 4],
            "a durable write syncs what is before it"
        );
    }

    #[test]
    fn a_standby_takes_each_copy_in_order_with_its_position_and_refuses_a_gap() {
        let copies = Copies::new(9, [1, 1, 1], 1 << 20);
        let engine = Memory::default();
        let changes: Arc<[Change]> = vec![(b"a".to_vec(), Some(b"1".to_vec()))].into();
        copies
            .copied(&engine, (1, 1), Arc::clone(&changes))
            .expect("the first");
        assert!(copies.copied(&engine, (1, 3), changes).is_err(), "a gap");
        assert_eq!(engine.read(b"a").expect("read"), Some(b"1".to_vec()));
        assert_eq!(positioned(&engine).expect("read"), Some((9, 2)));
        assert_eq!(copies.next(), [1, 2, 1]);
    }

    #[test]
    fn a_standby_too_far_behind_or_of_another_history_cannot_follow() {
        let copies = Arc::new(Copies::new(3, [1, 1, 1], 8));
        let engine = Copied::new(Memory::default(), 2, Arc::clone(&copies));
        for value in [b"aaaa", b"bbbb", b"cccc"] {
            engine.write(b"k", value).expect("written");
        }
        assert_eq!(copies.follows(3, [1, 1, 1]), Err(Behind::Past));
        assert_eq!(copies.follows(4, [1, 1, 4]), Err(Behind::Another));
        assert_eq!(copies.follows(3, [1, 1, 9]), Err(Behind::Another));
        assert_eq!(copies.follows(3, [1, 1, 3]), Ok(()));
        assert_eq!(copies.since(2, 1, 8), Err(Behind::Past));
    }
}
