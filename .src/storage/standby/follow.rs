//! A standby following its primary (`super`): it asks to be handed the
//! primary's writes from where it is, and takes them in order — first the
//! whole of each database where it cannot take them on from there, then
//! the writes taken meanwhile until it is caught up (`super::bootstrap`) —
//! until the primary goes silent, declines, stops in order, saying who
//! succeeds it (`super::succession`), or the node stops. What it took
//! is synced on a full batch, on each beat and when replay completes
//! the whole copy. Only a synced standby can report that it is ready.
//!
//! **A stop ends it at once** (open problems 94 and 100): the stop ends the
//! reads of the connection it follows on ([`Followed`], `net::reads`), so
//! one waiting for the primary's next frame — a beat away, or its silence
//! mid-copy — ends there on every operating system. A whole copy's wipe of
//! its own databases looks at the stop between its pages. Until 2026-11-22
//! a stop waited out both, and a standby the service manager stopped while
//! it was copied whole was killed 90 s later.
mod comparison;
use comparison::Comparison;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use net::reads::{Cut, Reads};
use net::watched::Watched;
use secret::DataKey;
use xcore::lock::Locked;

use super::super::wire::{self, Request};
use super::bootstrap::{BOOTSTRAP, Bootstrap};
use super::copies::DATABASES;
use super::error::StandbyError;
use super::position::position;
use super::succession::Ended;
use super::{EPOCH, Follow, Shipped, StorageNode};
use crate::encrypted_store::{DATA_KEY, OWN};
use crate::{BorrowedChange, PersistError, borrowed};

/// The most entries a page of a whole copy's wipe removes at once.
const PAGE: usize = 1024;

/// The engine key after every key an engine keeps.
pub(super) const LAST: [u8; 1024] = [0xff; 1024];

/// What a whole copy's wipe leaves in the runtime database: the node's own
/// standing — the latest epoch it met, kept before it took a role in it,
/// and that it is copying.
const STANDING: [&[u8]; 2] = [EPOCH, BOOTSTRAP];

/// A whole copy under way: the history it brings, the epoch of the primary
/// it comes from, and, once said for each database, where its copies follow
/// from and the write replay reaches before the copy is one state.
struct Whole {
    history: u128,
    epoch: u64,
    said: [Option<(u64, u64)>; DATABASES],
}

/// What a standby taking its primary's frames holds between them.
#[derive(Default)]
pub(super) struct Taking {
    /// Each database written since its last sync.
    pub(super) dirty: [bool; DATABASES],
    /// Completed write payloads since the last durability boundary.
    bytes: usize,
    whole: Option<Whole>,
    comparison: Option<Comparison>,
    pages: Option<(u8, u64, u64, u64, Bootstrap)>,
}

/// The connection a standby follows its primary on, while it does: what
/// ends its reads as it stops; and whether its primary has handed it
/// anything on it yet.
#[derive(Default)]
pub(super) struct Followed {
    cut: Mutex<Option<Cut>>,
    /// Set by the first frame its primary hands it on the connection held, so
    /// it is following only once its primary hands it writes: a stop of
    /// that primary hands over to it (`super::succession`).
    heard: AtomicBool,
}

impl Followed {
    /// The connection `cut` ends followed on from now, or none: nothing
    /// heard on it yet.
    fn hold(&self, cut: Option<Cut>) {
        self.heard.store(false, Ordering::SeqCst);
        *self.cut.locked() = cut;
    }

    /// The reads of the connection followed on ended, where there is one.
    pub(super) fn end(&self) {
        let cut = self.cut.locked().take();
        if let Some(cut) = cut {
            cut.end();
        }
    }

    /// Whether its primary has handed it a frame on the connection held.
    pub(super) fn heard(&self) -> bool {
        self.heard.load(Ordering::SeqCst)
    }
}

impl StorageNode {
    /// Follow the primary at `address` until it is lost or stops in order:
    /// how it ended, each database written since its last sync synced. A
    /// successor synced them already, so it syncs none again before it
    /// serves (open problem 141; until 2026-11-24 every database was synced
    /// again here).
    pub(super) fn follow(&self, address: &str) -> Ended {
        let mut taking = Taking::default();
        let incremental = self.engines[0]
            .read(DATA_KEY)
            .is_ok_and(|key| key.is_some());
        let mut followed = self.following(address, &mut taking, incremental);
        // An older primary closes an unknown request before its first frame.
        // Never switch protocols during a copy or bypass witness checks.
        if incremental && followed.is_err() && !self.followed.heard() && !self.stopping() {
            followed = self.following(address, &mut taking, false);
        }
        self.followed.hold(None);
        // Told apart from the node's own words (`StorageNode::told`).
        xcore::told::told(
            self.synced(&mut taking.dirty),
            "a standby's sync of the copies it took as it stopped following",
        );
        followed.unwrap_or_else(|problem| {
            let why = format!("stopped following {address}: {problem}");
            if !self.stopping() {
                self.told(&why);
            }
            Ended::Lost(why)
        })
    }

    /// Its primary's frames taken until the primary falls silent for the
    /// silence, on the node's clock, stops in order, or the node stops: read
    /// through the estate's watched connection (`net::watched`), its reads
    /// the stop's to end from the handshake on.
    fn following(
        &self,
        address: &str,
        taking: &mut Taking,
        incremental: bool,
    ) -> Result<Ended, StandbyError> {
        let mut connection = self.connect(address, self.silence())?;
        let reads = Reads::of(&connection.sock).map_err(StandbyError::Io)?;
        // Held before the stop is looked at, so a stop that ends nothing
        // yet is seen before the first read.
        self.followed.hold(Some(reads.cut()));
        let stopped = || Ok(Ended::Lost("it stops".to_string()));
        if self.stopping() {
            return stopped();
        }
        let asked = Request::Follow(self.asked(), incremental);
        // Its handshake is read as the first request is written.
        reads
            .waited(|| wire::send(&mut connection, &asked))
            .unwrap_or_else(|| Err(std::io::ErrorKind::ConnectionAborted.into()))
            .map_err(StandbyError::Io)?;
        let silent_after = net::watched::timeout(self.silence());
        connection
            .sock
            .set_read_timeout(Some(silent_after))
            .map_err(StandbyError::Io)?;
        let mut watched = Watched {
            silence: Some(self.silence()),
            ..Watched::new(&mut connection, reads, || self.clock.monotonic_nanos())
        };
        while !self.stopping() {
            let frame = super::shipped::receive(&mut watched)
                .map_err(|e| StandbyError::Silent(self.silence(), e))?
                .ok_or(StandbyError::Closed)?;
            // Handed its first frame, it is following: told, so its node
            // publishes it at once.
            if !self.followed.heard.swap(true, Ordering::SeqCst) {
                self.notify_settled();
                self.tell();
            }
            if taking.pages.is_some() && !matches!(frame, Shipped::Part(..)) {
                return Err(StandbyError::CutShort);
            }
            if let Shipped::Inventory(database, entries) = frame {
                let comparison = taking.comparison.as_mut().ok_or(StandbyError::NoStart)?;
                let needed = comparison.inventory(self, database, entries)?;
                if !needed.is_empty() {
                    std::io::Write::write_all(&mut watched, &needed).map_err(StandbyError::Io)?;
                    std::io::Write::flush(&mut watched).map_err(StandbyError::Io)?;
                }
                continue;
            }
            if let Shipped::Stopped(epoch, next, successor) = frame {
                return Ok(self.succeeding(&mut watched, (epoch, next, successor), taking));
            }
            let receipt = self.witness().is_some() && matches!(frame, Shipped::Beat(_));
            self.take(frame, taking)?;
            if receipt {
                // take(Beat) has synced every dirty database, including its position.
                std::io::Write::write_all(&mut watched, &[u8::from(self.bootstrap().is_ready())])
                    .map_err(StandbyError::Io)?;
                std::io::Write::flush(&mut watched).map_err(StandbyError::Io)?;
            }
        }
        stopped()
    }

    /// Where it asks to be followed from: where it is; or nowhere, so it is
    /// requesting a fresh snapshot while copying, or catching up on a copy
    /// from the primary of another epoch than the one it follows now, whose
    /// writes from where it is need not be those its pages reflect. Its
    /// place among the Storage nodes listed is its primary's to work out,
    /// from the certificate it proves (`super::proven`).
    pub(super) fn asked(&self) -> Follow {
        let epoch = self.held().epoch;
        let goes_on = match self.bootstrap() {
            Bootstrap::Ready => true,
            Bootstrap::Copying => false,
            Bootstrap::CatchingUp { epoch: copied, .. } => copied == epoch,
        };
        Follow {
            witness: self.witness_key(),
            epoch,
            history: if goes_on { self.copies.history() } else { 0 },
            next: self.copies.next(),
            bootstrap: self.bootstrap(),
        }
    }

    /// One frame of its primary's taken, in the order sent.
    ///
    /// # Errors
    ///
    /// Where the primary declines, a frame comes out of order or a write
    /// fails: it stops following then.
    pub(super) fn take(&self, frame: Shipped, taking: &mut Taking) -> Result<(), StandbyError> {
        let incremental = matches!(frame, Shipped::Reconcile(..));
        if taking.comparison.is_some()
            && !matches!(frame, Shipped::Entries(..) | Shipped::Copied(..))
        {
            return Err(StandbyError::CutShort);
        }
        match frame {
            Shipped::Inventory(..) => return Err(StandbyError::NoStart),
            Shipped::Beat(epoch) => {
                self.keep_epoch(epoch)?;
                self.synced(&mut taking.dirty)?;
                taking.bytes = 0;
            }
            Shipped::Part(database, number, first, total, changes) => {
                let at = usize::from(database);
                let end = first
                    .checked_add(changes.len() as u64)
                    .ok_or(StandbyError::CutShort)?;
                if changes.is_empty()
                    || end > total
                    || self.copies.next().get(at) != Some(&number)
                    || changes.iter().any(|(key, _)| key.starts_with(OWN))
                {
                    return Err(StandbyError::CutShort);
                }
                let previous = match taking.pages {
                    None if first == 0 && self.bootstrap() != Bootstrap::Copying => {
                        let previous = self.bootstrap();
                        // Durable before the first change. A disconnect at any later
                        // point forces a fresh copy and cannot promote a partial state.
                        self.bootstrapped(Bootstrap::Copying, &[])?;
                        previous
                    }
                    Some((db, n, offset, count, state))
                        if (db, n, offset, count) == (database, number, first, total) =>
                    {
                        state
                    }
                    _ => return Err(StandbyError::CutShort),
                };
                let engine = self.engines[at].as_ref();
                engine.apply_deferred(&borrowed(&changes))?;
                if end == total {
                    self.copies.finish_pages(engine, at, number)?;
                    self.bootstrapped(previous, &[])?;
                    taking.pages = None;
                } else {
                    taking.pages = Some((database, number, end, total, previous));
                }
            }
            Shipped::Copy(database, number, changes) => {
                let at = usize::from(database);
                taking.bytes = taking
                    .bytes
                    .saturating_add(super::replay::row_bytes(&changes));
                self.copies
                    .copied(self.engines[at].as_ref(), (at, number), changes.into())?;
                taking.dirty[at] = true;
            }
            Shipped::Whole(history, epoch, keys) | Shipped::Reconcile(history, epoch, keys) => {
                // Nothing held is any history's until the copy is whole, and
                // the node is not promoted until it is ready (`Bootstrap`).
                self.bootstrapped(Bootstrap::Copying, &[])?;
                self.copies.restart(0, [1; DATABASES]);
                taking.comparison = incremental.then(Comparison::default);
                self.prepare_snapshot(&keys, incremental)?;
                self.keep_epoch(epoch)?;
                taking.whole = Some(Whole {
                    history,
                    epoch,
                    said: [None; DATABASES],
                });
            }
            Shipped::Entries(database, entries) => {
                if let Some(comparison) = &mut taking.comparison {
                    comparison.accept(database, &entries)?;
                }
                let changes: Vec<BorrowedChange<'_>> = entries
                    .iter()
                    .filter(|(key, _)| !key.starts_with(OWN))
                    .map(|(key, value)| (key.as_slice(), Some(value.as_slice())))
                    .collect();
                let at = usize::from(database);
                for (key, value) in &changes {
                    taking.bytes = taking
                        .bytes
                        .saturating_add(key.len() + value.map_or(0, <[u8]>::len));
                }
                self.engines[at].apply_deferred(&changes)?;
                taking.dirty[at] = true;
            }
            Shipped::Copied(database, from, through) => {
                if let Some(comparison) = &mut taking.comparison {
                    comparison.finish(database)?;
                }
                let copying = taking.whole.as_mut().ok_or(StandbyError::NoStart)?;
                copying.said[usize::from(database)] = Some((from, through));
                if let Some(whole) = taking.whole.take_if(|w| w.said.iter().all(Option::is_some)) {
                    self.copied_whole(&whole)?;
                    taking.comparison = None;
                    taking.dirty = [false; DATABASES];
                }
            }
            Shipped::Declined(reason) => return Err(StandbyError::Declined(reason)),
            // Answered on the connection before it is taken: following ends
            // there (`super::succession`), the acknowledgment read there too.
            Shipped::Stopped(..) => return Err(StandbyError::StoppedInOrder),
            Shipped::Acknowledged(_) => return Err(StandbyError::Unkept),
        }
        // At once where what it took caught it up, so it is ready then:
        // until 2026-12-05 it waited for a frame past its span, which an
        // idle primary sends a beat later, and a standby caught up was said
        // ready a beat late, ten seconds under a ten-second beat.
        // A busy primary need not be idle for a beat. Bound deferred data
        // by the same batch size as shipping, even with an older primary.
        if taking.bytes >= super::ship::TURN || self.replayed() {
            self.synced(&mut taking.dirty)?;
            taking.bytes = 0;
        }
        Ok(())
    }

    /// Each database written since its last sync synced, its copies so far
    /// on disk (`Copies::sync`); then ready, where that caught it up
    /// (`StorageNode::caught_up`).
    pub(super) fn synced(&self, dirty: &mut [bool; DATABASES]) -> Result<(), PersistError> {
        let databases = self.engines.iter().zip(dirty.iter_mut()).enumerate();
        for (at, (engine, dirty)) in databases {
            if *dirty {
                self.copies.sync(at, engine.as_ref())?;
                *dirty = false;
            }
        }
        self.caught_up()
    }

    /// Every page of a whole copy in: each database's position written,
    /// durable, the runtime database's in one write with catching up as
    /// far as the primary said the copy reaches, and its writes numbered on
    /// from where its copies follow — ready at once where the primary took
    /// no write while it scanned, each database synced by its position.
    fn copied_whole(&self, whole: &Whole) -> Result<(), PersistError> {
        let from = whole.said.map(|said| said.map_or(1, |(from, _)| from));
        let through = whole
            .said
            .map(|said| said.map_or(1, |(_, through)| through));
        for (engine, from) in self.engines.iter().zip(from).skip(1) {
            engine.apply(&borrowed(&[position(whole.history, from)]))?;
        }
        let catching_up = Bootstrap::CatchingUp {
            epoch: whole.epoch,
            through,
        };
        self.bootstrapped(catching_up, &[position(whole.history, from[0])])?;
        self.copies.restart(whole.history, from);
        self.caught_up()
    }
}
