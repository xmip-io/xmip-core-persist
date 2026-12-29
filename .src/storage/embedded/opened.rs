//! The embedded Storage node opened: its three stores, each brought to this
//! build's schema, and its one writer started (`super`).

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use secret::{KekName, KeyStore};
use xcore::told::told;
use xcore::{Clock, SystemClock};

use super::super::columns::Columns;
use super::super::commit::{Committer, KEPT, sequence};
use super::super::monotonic_clock::MonotonicClock;
use super::super::row;
use super::super::schema::Database;
use super::super::watch::Watch;
use super::archiving::Archiving;
use super::{Embedded, XmipStorage, versioned};
use crate::{EncryptedStore, Engine, PersistError};

/// How many bytes of the records it wrote a Storage node's writer keeps
/// (`super::super::commit::kept`), where its `[tuning] storage_writer_kept`
/// does not say: sixteen mebibytes, some eight thousand Messages' claims,
/// Journeys and places between their Publication and their hand-on, above
/// what a node's Send pool holds in flight (ADR-0018, amendment 2026-11-15).
pub const WRITER_KEPT: usize = 16 * 1024 * 1024;

impl<R: Engine + 'static, A: Engine> Embedded<R, A> {
    /// The runtime database's store, for a test that reaches past the
    /// operations to the engine.
    #[must_use]
    pub fn runtime(&self) -> &EncryptedStore<R> {
        &self.runtime
    }

    /// The administration database's store, likewise.
    #[must_use]
    pub fn administration(&self) -> &EncryptedStore<A> {
        &self.administration
    }

    /// The audit database's store, likewise.
    #[must_use]
    pub fn audit(&self) -> &EncryptedStore<A> {
        &self.audit
    }

    /// At most `most` bytes of the records it wrote kept by its writer, the
    /// first kept let go of first past it: its `[tuning]
    /// storage_writer_kept`.
    pub fn keep_written(&self, most: usize) {
        self.kept.store(most, Ordering::Relaxed);
    }

    /// The node's databases over `runtime`, `administration` and `audit`,
    /// each sealed under its own data key wrapped by `keys` under `kek`.
    ///
    /// # Errors
    ///
    /// Where a store does not open — its key does not unwrap, its engine
    /// refuses — or the writer cannot start.
    pub fn open(
        runtime: R,
        administration: A,
        audit: A,
        keys: &dyn KeyStore,
        kek: &KekName,
    ) -> Result<Self, PersistError> {
        Self::over(
            EncryptedStore::open(runtime, keys, kek)?,
            EncryptedStore::open(administration, keys, kek)?,
            EncryptedStore::open(audit, keys, kek)?,
            Arc::new(SystemClock),
        )
    }

    /// The node over three stores already open, its time `clock` counted on
    /// monotonically (`MonotonicClock`), each brought to this build's schema,
    /// and the children of every Debatch sealed before it stopped published
    /// before anyone is answered: what sealed them may be gone, and nothing
    /// else would publish them (`super::super::commit::spool`).
    ///
    /// # Errors
    ///
    /// Where a database holds a schema version newer than this build's
    /// ([`PersistError::Schema`]), a store cannot record its version, or
    /// the writer cannot start.
    pub fn over(
        runtime: EncryptedStore<R>,
        administration: EncryptedStore<A>,
        audit: EncryptedStore<A>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, PersistError> {
        let node = Self::unreleased(runtime, administration, audit, clock)?;
        node.release_sealed();
        // The one Storage node there is: as it opens, the cluster starts.
        node.end_activation()?;
        Ok(node)
    }

    /// [`Embedded::over`] with nothing published: a Storage node of several
    /// publishes them once it is the primary, a page at a time, so its
    /// promotion waits for none of them (`super::super::standby`).
    pub(in crate::storage) fn unreleased(
        runtime: EncryptedStore<R>,
        administration: EncryptedStore<A>,
        audit: EncryptedStore<A>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, PersistError> {
        let now = row::nanos(clock.unix_timestamp_nanos());
        let versions = versioned::each((&runtime, &administration, &audit), now)?;
        let clock: Arc<dyn Clock> = Arc::new(MonotonicClock::new(clock));
        let runtime = Arc::new(runtime);
        let runtime_columns = Arc::new(Columns::of(Database::Runtime));
        let epoch = Arc::new(AtomicU64::new(0));
        let watch = Arc::new(Watch::default());
        let kept = Arc::new(AtomicUsize::new(WRITER_KEPT));
        let first = sequence(&runtime, KEPT)?;
        let committer = Committer::start(
            Arc::clone(&runtime),
            (
                Arc::clone(&clock),
                Arc::clone(&runtime_columns),
                Arc::clone(&epoch),
                Arc::clone(&watch),
            ),
            Arc::clone(&kept),
        )?;
        Ok(Self {
            epoch,
            runtime_columns,
            administration_columns: Columns::of(Database::Administration),
            audit_columns: Columns::of(Database::Audit),
            runtime,
            administration,
            audit,
            committer,
            clock,
            administering: Mutex::new(()),
            keeping: Mutex::new(first),
            versions,
            watch,
            kept,
            standbys: AtomicU64::new(0),
            archiving: Archiving::default(),
        })
    }

    /// Every sealed Debatch's children published, to the last page. One that
    /// cannot be is told, and the node opens: the next page asked for, by a
    /// receive or as a connection ends, goes on from where it stopped.
    fn release_sealed(&self) {
        let what = "children of sealed Debatches published as Storage opens";
        while let Some(true) = told(self.release_children(), what) {}
    }
}
