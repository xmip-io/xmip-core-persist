//! An engine a test steers: every call handed to the engine beneath, but a
//! sync or a durable write held until the test lets it go, a sync, a
//! durable write or a scan going on from a key failed, a panic once an
//! unsynced write is in, one unsynced write refused, or a write let in
//! between two pages of a scan, on demand; and every sync and durable write
//! counted. How a test stalls the Ledger between a write's answer and its
//! sync, stalls a disk past a bound, kills a process there or mid-way
//! through a whole copy, makes the disk refuse, writes while a whole copy
//! is read, or counts what a step makes durable.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use xcore::lock::{Locked, Waited};

use crate::{BorrowedChange, Change, Engine, Entry, PersistError, Reads};

/// What a test runs between two pages of a scan.
type Between = Box<dyn FnOnce() + Send>;

/// What a test tells a [`Hooked`] engine to do.
#[derive(Default)]
pub struct Hooks {
    /// Whether a sync waits until let go.
    holding: Mutex<bool>,
    woken: Condvar,
    /// How many syncs wait now.
    held: AtomicUsize,
    /// Whether a durable write waits until let go.
    holding_writes: Mutex<bool>,
    writes_woken: Condvar,
    /// How many durable writes wait now.
    writes_held: AtomicUsize,
    /// How many syncs and durable writes were asked so far.
    syncs: AtomicUsize,
    writes: AtomicUsize,
    failing_syncs: AtomicBool,
    failing_writes: AtomicBool,
    #[cfg(test)]
    refuse_next: AtomicBool,
    #[cfg(test)]
    lose_confirmation: AtomicBool,
    failing_scans: AtomicBool,
    panicking: AtomicBool,
    /// The change an unsynced write carrying it is refused for.
    refused: Mutex<Option<Change>>,
    /// What the next scan that goes on from a key runs first, once.
    between: Mutex<Option<Between>>,
    before_reopen: Mutex<Option<Between>>,
}

impl fmt::Debug for Hooks {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Hooks")
            .field("syncs", &self.syncs)
            .field("writes", &self.writes)
            .finish_non_exhaustive()
    }
}

impl Hooks {
    /// Run once when a planned stop prepares this engine for restart.
    pub fn before_reopen(&self, action: impl FnOnce() + Send + 'static) {
        *self.before_reopen.locked() = Some(Box::new(action));
    }

    /// Every sync from now on waits until [`Hooks::release_syncs`].
    pub fn hold_syncs(&self) {
        *self.holding.locked() = true;
    }

    /// Every sync waiting goes on, and none waits from now on.
    pub fn release_syncs(&self) {
        *self.holding.locked() = false;
        self.woken.notify_all();
    }

    /// Every durable write from now on — a write, a removal, a batch
    /// applied — waits until [`Hooks::release_writes`]: a disk stalled.
    pub fn hold_writes(&self) {
        *self.holding_writes.locked() = true;
    }

    /// Every durable write waiting goes on, and none waits from now on.
    pub fn release_writes(&self) {
        *self.holding_writes.locked() = false;
        self.writes_woken.notify_all();
    }

    /// Whether a durable write waits, by `within`.
    #[must_use]
    pub fn write_held(&self, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        while self.writes_held.load(Ordering::SeqCst) == 0 {
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::yield_now();
        }
        true
    }

    /// How many syncs and how many durable writes were asked so far.
    #[must_use]
    pub fn counted(&self) -> (usize, usize) {
        (
            self.syncs.load(Ordering::SeqCst),
            self.writes.load(Ordering::SeqCst),
        )
    }

    /// Every sync from now on fails, or none does: one held fails once let
    /// go.
    pub fn fail_syncs(&self, failing: bool) {
        self.failing_syncs.store(failing, Ordering::SeqCst);
    }

    /// Every write durable on return fails from now on, or none does.
    pub fn fail_writes(&self, failing: bool) {
        self.failing_writes.store(failing, Ordering::SeqCst);
    }

    /// Every scan that goes on from a key fails from now on, or none does:
    /// a whole copy read page by page cut short after its first page.
    pub fn fail_scans(&self, failing: bool) {
        self.failing_scans.store(failing, Ordering::SeqCst);
    }

    /// Every unsynced write from now on panics once it is in the engine,
    /// or none does.
    pub fn panic_after_deferred(&self, panicking: bool) {
        self.panicking.store(panicking, Ordering::SeqCst);
    }

    /// Every unsynced write carrying `change` fails from now on, nothing of
    /// it written; or, `None`, none does: a disk refusing one write.
    pub fn refuse_deferred(&self, change: Option<Change>) {
        *self.refused.locked() = change;
    }

    /// `then` run once, as the next scan that goes on from a key begins:
    /// between two pages of a scan read page by page.
    pub fn between_pages(&self, then: impl FnOnce() + Send + 'static) {
        *self.between.locked() = Some(Box::new(then));
    }

    /// Whether a sync waits, by `within`.
    #[must_use]
    pub fn wait_held(&self, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        while self.held.load(Ordering::SeqCst) == 0 {
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::yield_now();
        }
        true
    }

    fn sync(&self) -> Result<(), PersistError> {
        self.syncs.fetch_add(1, Ordering::SeqCst);
        released(&self.holding, &self.woken, &self.held);
        if self.failing_syncs.load(Ordering::SeqCst) {
            return Err(PersistError::engine("hooked", "the sync failed, as told"));
        }
        Ok(())
    }

    fn write(&self) -> Result<(), PersistError> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        released(&self.holding_writes, &self.writes_woken, &self.writes_held);
        if self.failing_writes.load(Ordering::SeqCst) {
            return Err(PersistError::engine("hooked", "the write failed, as told"));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn refuse_next_deferred(&self) {
        self.refuse_next.store(true, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn lose_next_confirmation(&self) {
        self.lose_confirmation.store(true, Ordering::SeqCst);
    }

    fn deferred(&self, batch: &[BorrowedChange<'_>]) -> Result<(), PersistError> {
        #[cfg(test)]
        if self.refuse_next.swap(false, Ordering::SeqCst) {
            return Err(PersistError::engine("hooked", "deferred write refused"));
        }
        let refused = self
            .refused
            .locked()
            .as_ref()
            .is_some_and(|(key, value)| batch.contains(&(key.as_slice(), value.as_deref())));
        if refused {
            return Err(PersistError::engine(
                "hooked",
                "the write was refused, as told",
            ));
        }
        Ok(())
    }

    fn scanned(&self, first: &[u8]) -> Result<(), PersistError> {
        if first.is_empty() {
            return Ok(());
        }
        let then = self.between.locked().take();
        if let Some(then) = then {
            then();
        }
        if self.failing_scans.load(Ordering::SeqCst) {
            return Err(PersistError::engine("hooked", "the scan failed, as told"));
        }
        Ok(())
    }
}

/// Once `holding` lets go, counted in `held` while it waits: a sync or a
/// durable write held until the test releases it.
fn released(holding: &Mutex<bool>, woken: &Condvar, held: &AtomicUsize) {
    let mut holding = holding.locked();
    held.fetch_add(1, Ordering::SeqCst);
    while *holding {
        holding = woken.waited(holding);
    }
    held.fetch_sub(1, Ordering::SeqCst);
    drop(holding);
}

/// `engine`, steered by its [`Hooks`].
pub struct Hooked<E> {
    engine: E,
    hooks: Arc<Hooks>,
}

impl<E: Engine> fmt::Debug for Hooked<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Hooked")
            .field("engine", &self.engine.engine())
            .field("hooks", &self.hooks)
            .finish()
    }
}

impl<E: Engine> Hooked<E> {
    /// `engine`, steered by `hooks`.
    pub fn new(engine: E, hooks: &Arc<Hooks>) -> Self {
        Self {
            engine,
            hooks: Arc::clone(hooks),
        }
    }

    /// The engine beneath.
    pub fn beneath(&self) -> &E {
        &self.engine
    }
}

impl<E: Engine> Engine for Hooked<E> {
    fn engine(&self) -> &'static str {
        self.engine.engine()
    }

    fn read(&self, key: &[u8]) -> Result<Option<Vec<u8>>, PersistError> {
        self.engine.read(key)
    }

    fn write(&self, key: &[u8], value: &[u8]) -> Result<(), PersistError> {
        self.hooks.write()?;
        self.engine.write(key, value)
    }

    fn write_new(&self, key: &[u8], value: &[u8]) -> Result<bool, PersistError> {
        self.hooks.write()?;
        self.engine.write_new(key, value)
    }

    fn remove(&self, key: &[u8]) -> Result<(), PersistError> {
        self.hooks.write()?;
        self.engine.remove(key)
    }

    fn apply(&self, batch: &[BorrowedChange<'_>]) -> Result<(), PersistError> {
        self.hooks.write()?;
        self.engine.apply(batch)
    }

    #[expect(
        clippy::panic_in_result_fn,
        reason = "test support: the panic a test asks for once the write is in the engine"
    )]
    fn apply_deferred(&self, batch: &[BorrowedChange<'_>]) -> Result<(), PersistError> {
        self.hooks.deferred(batch)?;
        self.engine.apply_deferred(batch)?;
        #[cfg(test)]
        if self.hooks.lose_confirmation.swap(false, Ordering::SeqCst) {
            self.engine.sync()?;
            return Err(PersistError::Unconfirmed {
                reason: "confirmation lost".to_string(),
            });
        }
        assert!(
            !self.hooks.panicking.load(Ordering::SeqCst),
            "a panic once the write is in the engine, as told"
        );
        Ok(())
    }

    fn prepare_reopen(&self) -> Result<(), PersistError> {
        let action = self.hooks.before_reopen.locked().take();
        if let Some(action) = action {
            action();
        }
        self.engine.prepare_reopen()
    }

    fn sync(&self) -> Result<(), PersistError> {
        self.hooks.sync()?;
        self.engine.sync()
    }

    fn scan(
        &self,
        first: &[u8],
        last: &[u8],
        most: usize,
        reverse: bool,
    ) -> Result<Vec<Entry>, PersistError> {
        self.hooks.scanned(first)?;
        self.engine.scan(first, last, most, reverse)
    }

    fn view(&self) -> Result<Box<dyn Reads + '_>, PersistError> {
        self.engine.view()
    }
}
