//! The following describes the default mode. A configured witness instead
//! arbitrates an exclusive writer and requires two durable copies (see witness).
//! A Storage node among several, each keeping the databases itself: one
//! is the primary, serving every operation, and the others are standbys,
//! each copying the primary's writes behind it, in order (ADR-0056,
//! amendments 2026-10-22, drafted, and 2026-11-08: the owner's design of
//! 2026-10-01 — *one primary Storage node takes every
//! write; standby Storage nodes copy asynchronously behind* — built for embedded
//! Storage nodes, which round robin alone cannot share a Ledger between).
//!
//! **Which is which is the Storage nodes' own to settle**, from the list
//! each is configured with — every Storage node of the cluster, in the
//! same order everywhere, the list a node reaches them through. Each asks
//! every one listed what it is now ([`Standing`]); it finds itself among
//! them by the process it answers as, never by a name. A primary that
//! answers is followed. **One is promoted only where every one listed
//! answered and none of them is a primary**. In the latest ready epoch,
//! recover the returning writer first, then compare copied positions,
//! taking the first listed of equals. A primary that vanishes —
//! killed, its machine lost, cut off — is not replaced; the others wait for
//! it to come back, since with no witness a primary cut off from them would
//! serve on beside the one promoted, and automatic failover returns with a
//! witness (the owner, 2026-11-08; ADR-0056, amendment 2026-11-08). **A
//! primary stopped in order hands over** (`succession`; the owner,
//! 2026-11-23; ADR-0056, amendments 2026-11-23 and 2026-11-24): every write
//! handed on, its stop drained, it names a standby holding every one its
//! successor, which keeps the next epoch, says so, and is promoted at once,
//! its stopped primary not asked once it acknowledged that epoch — waited
//! for as long as the successor says it is keeping it still, so a slow disk
//! lengthens the stop (amendment 2026-12-05); only a
//! Storage node listed follows, by the certificate it proves (`proven`).
//! Each promotion raises the epoch, and a
//! primary that finds one of a later epoch steps down; a node keeps the
//! latest epoch it met, and a primary of an earlier one is not asked
//! (`client`).
//!
//! **A standby copies the engines' writes, not the operations**
//! (`copies`): each write as the primary's engine took it, a keyed hash
//! and a sealed record, numbered in the order written, so what a standby
//! holds is what its primary held, and claims are decided once, by the
//! primary. It keeps the primary's data keys, each handed inside the
//! mutual TLS between them and wrapped under its own key-encryption key.
//! After replay eviction or a history change, returning peers compare
//! sealed records and transfer differences. Initial and legacy copies
//! take all entries. A node asking a standby is told it is a
//! standby, and asks the next listed (`client`).
//!
//! **Asynchronous, so a standby can lack the last writes.** The primary
//! answers before its standbys have a write, and hands one on only once it
//! is synced (`copies`); a primary stopped in order hands on everything it
//! wrote first and keeps its positions again, so it follows its successor on
//! from where it stopped. A killed writer reopens with no follower
//! positions. Recover its synced Ledger in a fresh history and copy it to
//! lagging peers. Permanent disk loss can still lose unreplicated writes.
//! **A standby copied whole is copying,
//! then catching up, then ready** (`bootstrap`; ADR-0056, amendment
//! 2026-11-12): its primary's pages reflect the writes taken while it
//! scanned in part, so it holds one state of its primary's only once it has
//! replayed them as far as the primary said the copy reaches; until then it
//! says so in its standing and is never promoted, across a restart too. One
//! holding no history's writes is copying from when it stands by a primary,
//! so one waiting for its first whole copy is never ready either (amendment
//! 2026-11-15).
//! Each epoch is kept, durable, before a role is taken in it; a promotion
//! whose epoch cannot be kept fails. What a failover loses and duplicates
//! is the README's *What a failover loses*. What a primary hands each
//! standby is counted, by the node its certificate names (`followers`).

mod administered;
mod bootstrap;
mod cadence;
mod copied;
mod copies;
mod delegated;
mod error;
mod finding;
mod follow;
mod followers;
mod lent;
mod maintained;
mod position;
mod proven;
mod replay;
mod role;
mod served;
mod ship;
mod shipped;
mod succession;
pub use cadence::Cadence;
mod timings;
mod turned;
mod witness;

pub use bootstrap::Bootstrap;
pub use copied::Copied;
pub use copies::{Behind, Copies, DATABASES};
pub use followers::Follower;
pub use lent::{Delegated, Lent, Now};
pub use shipped::{Follow, Shipped, Standing, Succeeding};
pub use timings::{BEAT, KEPT, SILENCE, Timings};
pub use turned::{Turn, Turned};

pub(crate) use position::POSITION;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
use std::thread::JoinHandle;
use std::time::Duration;
use xcore::lock::{Locked, ReadWriteLocked};
use xcore::{Clock, SystemClock};

use secret::{KekName, KeyStore};

use super::archived::AuditArchive;
use super::client::StorageClient;
use super::embedded::Embedded;
use super::server::ALPN;
use crate::{Engine, PersistError, RefusalAudit};
use role::{Held, Role, Told};

/// Where a Storage node keeps, in its runtime database, the latest epoch it
/// met.
const EPOCH: &[u8] = b"\0xmip-core-persist/epoch\0";

/// One database as a Storage node keeps it: its engine, its writes kept.
pub type Database = Copied<Arc<dyn Engine>>;

/// A Storage node's databases while it is the primary.
pub type Primary = Embedded<Database, Database>;

/// A Storage node of several: primary or standby, as they settle it.
pub struct StorageNode {
    process: u128,
    listed: Vec<String>,
    /// Its own place in `listed`, once it found itself among them by the
    /// process it answers as ([`StorageNode::place`]).
    place: OnceLock<usize>,
    engines: [Arc<dyn Engine>; DATABASES],
    keys: Arc<dyn KeyStore>,
    kek: KekName,
    copies: Arc<Copies>,
    /// How far its bootstrap by a whole copy is, as its runtime database
    /// keeps it ([`bootstrap`]).
    bootstrap: Mutex<Bootstrap>,
    held: RwLock<Held>,
    settled: Condvar,
    settling: Mutex<()>,
    config: Arc<tls::ClientConfig>,
    reaching: Arc<StorageClient>,
    timings: Timings,
    cadence: OnceLock<Mutex<cadence::Measured>>,
    /// What its standby's syncs, its primary's times and its own client's
    /// passing over are counted on.
    clock: Arc<dyn Clock>,
    /// Whether it has held a role in this run: a Storage node promoted as
    /// its first is the first primary the cluster has since it stopped whole.
    settled_before: AtomicBool,
    stopping: AtomicBool,
    /// The connection it follows its primary on, whose reads its stop ends.
    followed: follow::Followed,
    /// What ends the wait for a standby it is copying whole, as it stops.
    copying: net::reads::Cuts,
    /// Each standby it hands writes to, by the node its certificate names,
    /// and what it handed each ([`followers`]).
    followers: followers::Followers,
    finding: Mutex<Option<JoinHandle<()>>>,
    /// The last thing it had to say of its standing: why a promotion
    /// failed, that it stepped down.
    last: Mutex<Option<String>>,
    /// How many operations its databases are lent to now.
    lent: AtomicUsize,
    /// Set once a stop has waited for every operation lent, or the bound,
    /// its databases then taking no write more: what its standbys are
    /// handed is then all it wrote.
    drained: AtomicBool,
    /// Set where its stop drained and synced: only then does it name a
    /// successor (open problem 136).
    handing: AtomicBool,
    /// Set once its stop has said who succeeds it, or that none does: until
    /// then an operation asked of it is held, never refused before its
    /// successor can take it (open problem 139).
    handed: AtomicBool,
    /// Set from its answer that it kept the epoch it succeeds in until it
    /// serves, or cannot: an operation asked of it meanwhile is held until
    /// it serves (open problem 139).
    succeeding: AtomicBool,
    /// How many connections it hands writes on, or refuses to: what a stop
    /// in order waits for, each hand-over said ([`succession`]).
    shipping: AtomicUsize,
    /// The place of the standby it named its successor as it stopped in
    /// order, once named: one, whichever was handed every write first.
    successor: Mutex<Option<u32>>,
    /// How often that successor said it is keeping its epoch still: each
    /// time counts the silence its stop waits within from then
    /// ([`StorageNode::settle_while_heard`]; open problem 161).
    successor_heard: AtomicUsize,
    /// The leaf certificate each Storage node listed presented as it was
    /// last asked its standing: what one proves itself by to follow
    /// ([`proven`]).
    presented: Mutex<Vec<Option<Vec<u8>>>>,
    /// Its asking every one listed again, for a leaf none presented: one
    /// round at a time, none within a silence of the last ([`proven`]).
    asked_again: proven::AskedAgain,
    /// What it tells each time its standing changes: its node publishes at
    /// once (open problem 140).
    telling: Mutex<Option<Told>>,
    /// What it tells each turn of its part in the cluster to ([`turned`]).
    recording: Mutex<Option<turned::Recorded>>,
    /// Set once what its stop in order came to was told.
    concluded: AtomicBool,
    /// Where its audit goes once kept its window, while it is the primary.
    archiving: OnceLock<(Duration, Arc<dyn AuditArchive>)>,
    /// Told of each record its databases refuse, while it is the primary.
    refusals: OnceLock<Arc<dyn RefusalAudit>>,
}

/// Who it is among those listed and how far its work is — never its keys
/// or its client configuration, which hold secrets.
impl std::fmt::Debug for StorageNode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StorageNode")
            .field("process", &self.process)
            .field("listed", &self.listed)
            .field("place", &self.place)
            .field("stopping", &self.stopping)
            .field("lent", &self.lent)
            .field("shipping", &self.shipping)
            .finish_non_exhaustive()
    }
}

impl StorageNode {
    /// A Storage node over `engines` — runtime, administration, audit —
    /// sealed under `kek` in `keys`, one of the Storage nodes `listed`,
    /// presenting `identity` to the others and to a primary it asks for
    /// its own work, on the operating system's clock. It serves nothing and
    /// settles nothing until [`StorageNode::start`].
    ///
    /// # Errors
    ///
    /// Where an engine cannot be read, `listed` is empty or names an
    /// address with no port, or `identity` makes no client.
    pub fn new(
        engines: [Arc<dyn Engine>; DATABASES],
        keys: (Arc<dyn KeyStore>, KekName),
        listed: &[String],
        identity: &tls::Identity,
        timings: Timings,
    ) -> Result<Arc<Self>, PersistError> {
        let clock = Arc::new(SystemClock);
        Self::with_clock(engines, keys, listed, identity, timings, clock)
    }

    /// [`StorageNode::new`] on `clock`.
    ///
    /// # Errors
    ///
    /// As [`StorageNode::new`].
    pub fn with_clock(
        engines: [Arc<dyn Engine>; DATABASES],
        (keys, kek): (Arc<dyn KeyStore>, KekName),
        listed: &[String],
        identity: &tls::Identity,
        timings: Timings,
        clock: Arc<dyn Clock>,
    ) -> Result<Arc<Self>, PersistError> {
        let positions = engines
            .iter()
            .map(|engine| position::positioned(engine.as_ref()))
            .collect::<Result<Vec<_>, _>>()?;
        let history = positions.first().copied().flatten().map(|(h, _)| h);
        let same = positions
            .iter()
            .all(|at| at.is_some_and(|(h, _)| Some(h) == history));
        let (history, next) = match (same, history) {
            (true, Some(history)) => (history, [0, 1, 2].map(|d| positions[d].map_or(1, |p| p.1))),
            _ => (0, [1; DATABASES]),
        };
        let epoch = match engines[0].read(EPOCH)? {
            None => 0,
            Some(bytes) => {
                u64::from_be_bytes(bytes.try_into().map_err(|_bytes| PersistError::Failed {
                    reason: "invalid Storage epoch".into(),
                })?)
            }
        };
        let bootstrap = bootstrap::kept(engines[0].as_ref())?;
        // A whole copy may temporarily contain two histories. A ready
        // store cannot. Never reinterpret conflicting positions as absent.
        if bootstrap.is_ready() {
            let mut histories = positions.iter().flatten().map(|(id, _)| id);
            if let Some(first) = histories.next()
                && histories.any(|id| id != first)
            {
                return Err(PersistError::Failed {
                    reason: "conflicting Storage replication histories".into(),
                });
            }
        }
        let (timeout, pass_over) = (timings.timeout, timings.pass_over);
        let reaching =
            StorageClient::with_clock(listed, identity, timeout, pass_over, Arc::clone(&clock))?;
        let config = identity
            .client()
            .map_err(|error| PersistError::Unreachable {
                reason: error.message,
            })?;
        Ok(Arc::new(Self {
            process: u128::from_be_bytes(codec::random::array()),
            listed: listed.to_vec(),
            place: OnceLock::new(),
            engines,
            keys,
            kek,
            copies: Arc::new(Copies::new(history, next, timings.kept)),
            bootstrap: Mutex::new(bootstrap),
            held: RwLock::new(Held {
                epoch,
                promised: 0,
                role: Role::Finding,
            }),
            settled: Condvar::new(),
            settling: Mutex::new(()),
            config: Arc::new(tls::alpn::offering(config, &[ALPN])),
            reaching: Arc::new(reaching),
            timings,
            cadence: OnceLock::new(),
            clock,
            settled_before: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            followed: follow::Followed::default(),
            copying: net::reads::Cuts::default(),
            followers: followers::Followers::default(),
            finding: Mutex::new(None),
            last: Mutex::new(None),
            lent: AtomicUsize::new(0),
            drained: AtomicBool::new(false),
            handing: AtomicBool::new(false),
            handed: AtomicBool::new(false),
            succeeding: AtomicBool::new(false),
            shipping: AtomicUsize::new(0),
            successor: Mutex::new(None),
            successor_heard: AtomicUsize::new(0),
            presented: Mutex::new(vec![None; listed.len()]),
            asked_again: proven::AskedAgain::default(),
            telling: Mutex::new(None),
            recording: Mutex::new(None),
            concluded: AtomicBool::new(false),
            archiving: OnceLock::new(),
            refusals: OnceLock::new(),
        }))
    }

    /// Settle with the others what it is, and keep settling it, on a thread
    /// of its own; return once it is primary or standby, or `within` has
    /// passed. Its server must already be listening, so that it finds
    /// itself among those listed.
    ///
    /// # Errors
    ///
    /// Where the thread cannot be started.
    pub fn start(self: &Arc<Self>, within: Duration) -> Result<(), PersistError> {
        let node = Arc::clone(self);
        let thread = std::thread::Builder::new()
            .name("xmip-storage-standing".to_string())
            .spawn(move || node.find())
            .map_err(|error| PersistError::engine("xmip-storage", error))?;
        *self.finding.locked() = Some(thread);
        self.settle_while(within, || self.is_finding());
        Ok(())
    }

    fn stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    fn held(&self) -> std::sync::RwLockReadGuard<'_, Held> {
        self.held.read_locked()
    }

    /// Its place among the Storage nodes listed, from zero, found by the
    /// process it answers as and never by a name: what its node's
    /// membership row says. None until it has asked them once and answered
    /// itself, which its start waits for.
    #[must_use]
    pub fn place(&self) -> Option<usize> {
        self.place.get().copied()
    }
}

impl Drop for StorageNode {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests;
