//! A primary handing its writes to a standby that asked (`super`): from
//! where the standby is, or the whole of each database first where it
//! cannot take them on from there, then each write as it is kept, and a
//! beat while there is none. A primary stopped in order hands on what it
//! wrote, then says it stopped and who succeeds it, before the connection
//! ends (`super::succession`). What it hands is counted against the
//! standby as each frame is sent (`super::followers`), and each standby that
//! begins or ends following is told to every wait on the primary
//! (`Watched::Standbys`).

mod encoded;
mod output;

use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};

use net::reads::Reads;
use net::watched::Watched;

use super::super::wire;
use super::copies::DATABASES;
use super::error::StandbyError;
use super::follow::LAST;
use super::followers::Handed;
use super::replay::{CatchUp, Stored};
use super::succession::shipping;
use super::{Bootstrap, Follow, Shipped, StorageNode};
use crate::Engine;
use crate::encrypted_store::{DATA_KEY, OWN};
use encoded::emit;
pub(super) use encoded::{encode, encode_page};

/// The most bytes of copies one turn hands on of a database.
pub(super) const TURN: usize = 4 * 1024 * 1024;

/// The most entries a page of a whole copy carries.
pub(super) const PAGE: usize = 256;

impl StorageNode {
    /// Hand this node's writes to the standby that asked `asked` on
    /// `connection`, its `reads` its server's to end and each waiting for
    /// the standby within the silence — the node its certificate names,
    /// where it names one, from the address it connected from, at `place`
    /// among the Storage nodes listed as its certificate proves it
    /// (`super::proven`) — until it is no longer the primary, the standby
    /// goes or the node or `server` stops; what declines it is said to it.
    pub(crate) fn ship(
        &self,
        (connection, reads): (tls::GuardedServer, Reads),
        (asked, place, incremental): (&Follow, usize, bool),
        (standby, server): ((Option<&str>, &str), &AtomicBool),
    ) {
        if asked.witness != self.witness_key() {
            self.told("replication refused: witness settings differ");
            return;
        }
        let connection = &mut Watched::new(connection, reads, || self.clock.monotonic_nanos());
        let epoch = self.held().epoch;
        let _shipping = shipping(self);
        let at = u32::try_from(place).ok();
        let handed = self
            .followers
            .began(standby, (asked.next, at, asked.bootstrap));
        self.standbys_moved();
        let shipped = self.shipping(connection, (asked, place, incremental), (&handed, server));
        if let Some(witness) = self.witness() {
            witness.disconnected(epoch);
        }
        self.followers.ended(&handed);
        self.standbys_moved();
        if let Err(reason) = shipped {
            #[expect(
                clippy::let_underscore_must_use,
                reason = "a standby that went hears nothing more; one still there is told why"
            )]
            let _ = wire::send(connection, &Shipped::Declined(reason.to_string()));
        }
    }

    /// Who follows it, or how far one's copy is, changed: told to every wait
    /// on its databases while it is the primary, so a node waiting reads its
    /// list again ([`StorageNode::followers`]), and to its own node.
    fn standbys_moved(&self) {
        if let Some(primary) = self.primary() {
            primary.standbys_moved();
            self.tell();
        }
    }

    /// The standby's answer waited for on `connection` for the silence as it
    /// is now, counted from now.
    ///
    /// # Errors
    ///
    /// Where the socket takes no timeout: the standby went.
    pub(super) fn awaited(
        &self,
        connection: &mut Watched<tls::GuardedServer, impl Fn() -> i128>,
    ) -> Result<(), StandbyError> {
        let silence = Some(self.silence());
        if connection.silence != silence {
            let within = silence.map(net::watched::timeout);
            let sock = &connection.reading.sock;
            sock.set_read_timeout(within).map_err(StandbyError::Io)?;
            connection.silence = silence;
        }
        connection.heard = (connection.now)();
        Ok(())
    }

    /// A beat, and where a witness is kept the standby's receipt of it, its
    /// silence counted from the beat. A stop leaves a receipt on its way to
    /// come, since the writes handed on after it need the connection.
    fn checkpoint(
        &self,
        connection: &mut Watched<tls::GuardedServer, impl Fn() -> i128>,
        epoch: u64,
        next: [u64; DATABASES],
    ) -> Result<(), StandbyError> {
        send(connection, &Shipped::Beat(epoch))?;
        if let Some(witness) = self.witness() {
            let mut receipt = [0];
            self.awaited(connection)?;
            connection
                .read_exact(&mut receipt)
                .map_err(StandbyError::Io)?;
            match receipt[0] {
                1 if witness.confirmed(epoch, next) => self.notify_settled(),
                1 => {}
                0 => witness.disconnected(epoch),
                _ => return Err(StandbyError::CutShort),
            }
        }
        Ok(())
    }

    fn shipping(
        &self,
        connection: &mut Watched<tls::GuardedServer, impl Fn() -> i128>,
        (asked, place, incremental): (&Follow, usize, bool),
        (handed, server): (&Handed, &AtomicBool),
    ) -> Result<(), StandbyError> {
        let epoch = self.held().epoch;
        if !self.is_primary() {
            return Err(StandbyError::NotPrimary(self.said()));
        }
        if asked.epoch > epoch {
            return Err(StandbyError::Earlier {
                epoch,
                met: asked.epoch,
            });
        }
        let mut guards = std::array::from_fn(|_| None);
        let mut next = if self.copies.follows(asked.history, asked.next).is_ok() {
            asked.next
        } else {
            // Copied whole, it holds none of this history's writes yet.
            handed.copied(Bootstrap::Copying, [1; DATABASES]);
            self.standbys_moved();
            self.copying.take(&connection.reads);
            let (from, through) = self.whole(
                connection,
                incremental,
                (epoch, handed, server),
                &mut guards,
            )?;
            self.copying.release(&connection.reads);
            handed.copied(Bootstrap::CatchingUp { epoch, through }, from);
            self.standbys_moved();
            from
        };
        // A frame at once, so it is following before this node has a write
        // to hand it: until 2026-11-24 an idle primary handed a new follower
        // its first beat a beat later, and its node said it ready that late
        // (open problem 140).
        self.checkpoint(connection, epoch, next)?;
        loop {
            // What it waits on read first, then whether it stops: a stop
            // drains, then wakes it, so either it sees the stop or the wake
            // comes after `seen` and its wait returns at once. Read the other
            // way round, a stop between the two was waited out a whole beat.
            let seen = self.copies.count();
            // Its last writes are handed on once no operation is under way,
            // every one synced (`super::succession`).
            let drained = self.drained.load(Ordering::SeqCst);
            let stopping = drained || server.load(Ordering::SeqCst);
            if !self.is_primary() {
                return Err(StandbyError::SteppedDown(self.said()));
            }
            let moved = self.turn(connection, &mut next, handed, &mut guards)?;
            // Signal the end of a nonempty replication turn immediately.
            // The same frame already flushes a standby on an idle heartbeat.
            if moved && !stopping {
                self.checkpoint(connection, epoch, next)?;
            }
            if stopping && !moved {
                // The node stopped in order, not its server alone: it says
                // so, and who succeeds it.
                if drained {
                    self.hand_over(connection, (place, next), epoch)?;
                }
                return Ok(());
            }
            if !moved {
                self.copies.wait(seen, self.beat());
                if self.copies.count() == seen {
                    self.checkpoint(connection, epoch, next)?;
                }
            }
        }
    }

    /// One turn: each write synced since `next`, up to [`TURN`] bytes of each
    /// database. Small writes share a buffer and large values stream directly.
    /// A turn ends with one flush. This avoids a write and a
    /// flush each, which cost a standby catching up some 60 µs a write on
    /// Windows, so a primary stopping in order handed on 180 writes behind
    /// for 11 ms before it could say who succeeds it (2026-11-23). Counted
    /// against the standby once written. Whether it handed on any.
    ///
    /// # Errors
    ///
    /// Where the standby is further behind than this node keeps, or went.
    fn turn(
        &self,
        connection: &mut impl Write,
        next: &mut [u64; DATABASES],
        handed: &Handed,
        guards: &mut [Option<CatchUp>; DATABASES],
    ) -> Result<bool, StandbyError> {
        let mut output = output::Output::default();
        for (database, next) in next.iter_mut().enumerate() {
            let copies = self
                .copies
                .shipping(database, *next, &mut guards[database])
                .map_err(StandbyError::Behind)?;
            let at = u8::try_from(database).unwrap_or_default();
            for (number, changes) in copies {
                match changes {
                    Stored::Memory(write) => emit(&mut output, connection, at, number, &write),
                    Stored::File(file) => {
                        output.forward(connection, &mut file.reader(), file.frames, file.bytes)
                    }
                }
                .map_err(StandbyError::Io)?;
                *next = number + 1;
            }
        }
        let moved = output
            .finish(connection, handed)
            .map_err(StandbyError::Went)?;
        if handed.reached(*next) {
            self.standbys_moved();
        }
        Ok(moved)
    }

    /// The whole of each database handed on, with its data key: where the
    /// standby's copies follow from in each, and the write its replay
    /// reaches before what the pages hold is one state of this node's
    /// (`super::bootstrap`; ADR-0056, amendment 2026-11-12). Each page's
    /// entries are counted against the standby, `handed`, as it is sent.
    /// The node or its `server` stopping cuts it short before the next
    /// page, and ends a wait for the standby's answer to one: the standby
    /// is copying still, never promoted, and copied whole
    /// again by the primary it follows next. Until 2026-11-22 a primary's
    /// stop lasted as long as the copy it was handing on.
    fn whole(
        &self,
        connection: &mut Watched<tls::GuardedServer, impl Fn() -> i128>,
        incremental: bool,
        (epoch, handed, server): (u64, &Handed, &AtomicBool),
        guards: &mut [Option<CatchUp>; DATABASES],
    ) -> Result<([u64; DATABASES], [u64; DATABASES]), StandbyError> {
        let stopped = || self.stopping() || server.load(Ordering::SeqCst);
        let mut keys = Vec::with_capacity(DATABASES);
        for engine in &self.engines {
            let wrapped = engine.read(DATA_KEY)?.ok_or(StandbyError::NoDataKey)?;
            let key = self
                .keys
                .unwrap(&self.kek, &wrapped)
                .map_err(StandbyError::Key)?;
            keys.push(key.handed().to_vec());
        }
        let history = self.copies.history();
        let start = if incremental {
            Shipped::Reconcile(history, epoch, keys)
        } else {
            Shipped::Whole(history, epoch, keys)
        };
        send(connection, &start)?;
        let mut from = [1; DATABASES];
        let mut reaches = [1; DATABASES];
        for (database, engine) in self.engines.iter().enumerate() {
            let number = u8::try_from(database).unwrap_or_default();
            let (start, guard) = self.copies.protect(database);
            from[database] = start;
            guards[database] = Some(guard);
            let mut first = Vec::new();
            loop {
                if stopped() {
                    return Err(StandbyError::CutShort);
                }
                let page = engine.copy_page(&first, &LAST, PAGE, TURN)?;
                let Some((last, _)) = page.last() else {
                    break;
                };
                first = [last.as_slice(), &[0]].concat();
                let entries = page.into_iter().filter(|(key, _)| !key.starts_with(OWN));
                if incremental {
                    self.awaited(connection)?;
                    output::compare(connection, number, entries, handed)?;
                } else {
                    output::snapshot(connection, number, entries, handed)?;
                }
            }
            if incremental {
                let size = send(connection, &Shipped::Inventory(number, Vec::new()))?;
                handed.paged(0, size);
            }
            // The pages were read while writes went on, so they may reflect a
            // write in part. A write is numbered under the lock it is written
            // under (`Copies::written`), so every write they can reflect is
            // numbered before the next number now: once the standby has
            // replayed up to it, what it holds is one state of this database.
            let through = self.copies.next()[database];
            reaches[database] = through;
            // Every entry handed on was written before this sync began, so
            // the copy is whole only of what is on disk here.
            self.copies.sync(database, engine.as_ref())?;
            send(
                connection,
                &Shipped::Copied(number, from[database], through),
            )?;
        }
        Ok((from, reaches))
    }
}

/// `frame` handed to the standby on `connection`, and how many bytes it
/// took.
pub(super) fn send(connection: &mut impl Write, frame: &Shipped) -> Result<usize, StandbyError> {
    wire::sent(connection, frame).map_err(StandbyError::Went)
}
