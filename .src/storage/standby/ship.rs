//! A primary handing its writes to a standby that asked (`super`): from
//! where the standby is, or the whole of each database first where it
//! cannot take them on from there, then each write as it is kept, and a
//! beat while there is none. A primary stopped in order hands on what it
//! wrote, then says it stopped and who succeeds it, before the connection
//! ends (`super::succession`). What it hands is counted against the
//! standby as each frame is sent (`super::followers`), and each standby that
//! begins or ends following is told to every wait on the primary
//! (`Watched::Standbys`).

use std::error::Error;
use std::fmt;
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use net::NetError;
use secret::SecretError;
use tls::TlsError;

use super::super::wire::{self, Answer};
use super::copies::{Behind, DATABASES};
use super::follow::LAST;
use super::followers::Handed;
use super::succession::shipping;
use super::{Follow, Shipped, StorageNode};
use crate::encrypted_store::{DATA_KEY, OWN};
use crate::{Engine, PersistError};

/// The most bytes of copies one turn hands on of a database.
const TURN: usize = 4 * 1024 * 1024;

/// The most entries a page of a whole copy carries.
const PAGE: usize = 256;

impl StorageNode {
    /// Hand this node's writes to the standby that asked `asked` on
    /// `connection` — the node its certificate names, where it names one,
    /// from the address it connected from, at `place` among the Storage
    /// nodes listed as its certificate proves it (`super::proven`) — until
    /// it is no longer the primary, the standby goes or the node or `server`
    /// stops; what declines it is said to it.
    pub(crate) fn ship(
        &self,
        connection: &mut (impl Read + Write),
        (asked, place): (&Follow, usize),
        (standby, server): ((Option<&str>, &str), &AtomicBool),
    ) {
        let _shipping = shipping(self);
        let at = u32::try_from(place).ok();
        let handed = self.followers.began(standby, (asked.next, at));
        self.standbys_moved();
        let shipped = self.shipping(connection, (asked, place), (&handed, server));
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

    /// Who follows it changed, told to every wait on its databases while it
    /// is the primary: a node waiting reads its list again
    /// ([`StorageNode::followers`]).
    fn standbys_moved(&self) {
        if let Some(primary) = self.primary() {
            primary.standbys_moved();
        }
    }

    fn shipping(
        &self,
        connection: &mut (impl Read + Write),
        (asked, place): (&Follow, usize),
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
        let mut next = if self.copies.follows(asked.history, asked.next).is_ok() {
            asked.next
        } else {
            // Copied whole, it holds none of this history's writes yet.
            handed.reached([1; DATABASES]);
            self.whole(connection, (epoch, handed, server))?
        };
        // A frame at once, so it is following before this node has a write
        // to hand it: until 2026-11-24 an idle primary handed a new follower
        // its first beat a beat later, and its node said it ready that late
        // (open problem 140).
        send(connection, &Shipped::Beat(epoch))?;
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
            let moved = self.turn(connection, &mut next, handed)?;
            if stopping && !moved {
                // The node stopped in order, not its server alone: it says
                // so, and who succeeds it.
                if drained {
                    self.hand_over(connection, (place, next), epoch)?;
                }
                return Ok(());
            }
            if !moved {
                self.copies.wait(seen, self.timings.beat);
                if self.copies.count() == seen {
                    send(connection, &Shipped::Beat(epoch))?;
                }
            }
        }
    }

    /// One turn: each write synced since `next`, up to [`TURN`] bytes of each
    /// database, handed on in one write — a frame each, never a write and a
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
    ) -> Result<bool, StandbyError> {
        let (mut frames, mut sizes) = (Vec::new(), Vec::new());
        for (database, next) in next.iter_mut().enumerate() {
            let copies = self
                .copies
                .since(database, *next, TURN)
                .map_err(StandbyError::Behind)?;
            let at = u8::try_from(database).unwrap_or_default();
            for (number, changes) in copies {
                let copy = Shipped::Copy(at, number, changes.to_vec());
                sizes.push(wire::appended(&mut frames, &copy).map_err(StandbyError::Io)?);
                *next = number + 1;
            }
        }
        if !frames.is_empty() {
            connection
                .write_all(&frames)
                .and_then(|()| connection.flush())
                .map_err(StandbyError::Went)?;
        }
        for bytes in &sizes {
            handed.wrote(*bytes);
        }
        handed.reached(*next);
        Ok(!sizes.is_empty())
    }

    /// The whole of each database handed on, with its data key: where the
    /// standby's copies follow from in each, and the write its replay
    /// reaches before what the pages hold is one state of this node's
    /// (`super::bootstrap`; ADR-0056, amendment 2026-11-12). Each page's
    /// entries are counted against the standby, `handed`, as it is sent.
    /// The node or its `server` stopping cuts it short before the next
    /// page: the standby is copying still, never promoted, and copied whole
    /// again by the primary it follows next. Until 2026-11-22 a primary's
    /// stop lasted as long as the copy it was handing on.
    fn whole(
        &self,
        connection: &mut impl Write,
        (epoch, handed, server): (u64, &Handed, &AtomicBool),
    ) -> Result<[u64; DATABASES], StandbyError> {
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
        send(connection, &Shipped::Whole(history, epoch, keys))?;
        let mut from = [1; DATABASES];
        for (database, engine) in self.engines.iter().enumerate() {
            let number = u8::try_from(database).unwrap_or_default();
            from[database] = self.copies.next()[database];
            let mut first = Vec::new();
            loop {
                if stopped() {
                    return Err(StandbyError::CutShort);
                }
                let page = engine.scan(&first, &LAST, PAGE, false)?;
                let Some((last, _)) = page.last() else {
                    break;
                };
                first = [last.as_slice(), &[0]].concat();
                let entries: Vec<_> = page
                    .into_iter()
                    .filter(|(key, _)| !key.starts_with(OWN))
                    .collect();
                let count = entries.len();
                let bytes = send(connection, &Shipped::Entries(number, entries))?;
                handed.paged(count, bytes);
            }
            // The pages were read while writes went on, so they may reflect a
            // write in part. A write is numbered under the lock it is written
            // under (`Copies::written`), so every write they can reflect is
            // numbered before the next number now: once the standby has
            // replayed up to it, what it holds is one state of this database.
            let through = self.copies.next()[database];
            // Every entry handed on was written before this sync began, so
            // the copy is whole only of what is on disk here.
            self.copies.sync(database, engine.as_ref())?;
            send(
                connection,
                &Shipped::Copied(number, from[database], through),
            )?;
        }
        Ok(from)
    }
}

/// `frame` handed to the standby on `connection`, and how many bytes it
/// took.
pub(super) fn send(connection: &mut impl Write, frame: &Shipped) -> Result<usize, StandbyError> {
    wire::sent(connection, frame).map_err(StandbyError::Went)
}

/// Why a primary's handing on to a standby, or a standby's following of its
/// primary, ended, in the words each says it in.
#[derive(Debug)]
pub(super) enum StandbyError {
    Persist(PersistError),
    Key(SecretError),
    Net(NetError),
    Tls(TlsError),
    Io(io::Error),
    /// The standby a frame was handed to went.
    Went(io::Error),
    /// The primary said nothing for the silence.
    Silent(Duration, io::Error),
    /// The primary ended the connection.
    Closed,
    /// A whole copy's end came with no start.
    NoStart,
    Declined(String),
    StoppedInOrder,
    /// An acknowledgment of an epoch never kept.
    Unkept,
    /// It is the primary no more: what it says of itself.
    NotPrimary(String),
    SteppedDown(String),
    /// A primary of `epoch`, before the epoch its standby `met`.
    Earlier {
        epoch: u64,
        met: u64,
    },
    /// Further behind than this node keeps: which way, for its `Debug`.
    Behind(
        #[expect(
            dead_code,
            reason = "read by its Debug alone; its words are the same either way"
        )]
        Behind,
    ),
    NoDataKey,
    /// The node stops: its whole copy is cut short.
    CutShort,
    /// Another answer than its standing to what it is.
    Answered(Box<Option<Answer>>),
    /// A standby not ready, as its bootstrap says.
    NotReady(String),
    /// It holds the writes before `held`, its primary those before `next`.
    Holds {
        held: [u64; DATABASES],
        next: [u64; DATABASES],
    },
    /// It met another epoch than its primary's.
    Met {
        met: u64,
        epoch: u64,
    },
}

impl fmt::Display for StandbyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Persist(error) => fmt::Display::fmt(error, f),
            Self::Key(error) => fmt::Display::fmt(error, f),
            Self::Net(error) => fmt::Display::fmt(error, f),
            Self::Tls(error) => fmt::Display::fmt(error, f),
            Self::Io(error) => fmt::Display::fmt(error, f),
            Self::Went(error) => write!(f, "the standby went: {error}"),
            Self::Silent(silence, error) => write!(f, "heard nothing for {silence:?}: {error}"),
            Self::Closed => f.write_str("the primary ended the connection"),
            Self::NoStart => f.write_str("a whole copy's end with no start"),
            Self::Declined(reason) => write!(f, "declined: {reason}"),
            Self::StoppedInOrder => f.write_str("the primary stopped in order"),
            Self::Unkept => f.write_str("an acknowledgment of an epoch never kept"),
            Self::NotPrimary(said) => f.write_str(said),
            Self::SteppedDown(said) => write!(f, "{said} stepped down"),
            Self::Earlier { epoch, met } => write!(
                f,
                "a primary of epoch {epoch}, before the epoch {met} its standby met"
            ),
            Self::Behind(_) => {
                f.write_str("the standby fell further behind than this Storage node keeps")
            }
            Self::NoDataKey => f.write_str("a database with no data key"),
            Self::CutShort => {
                f.write_str("this Storage node is stopping: its whole copy is cut short")
            }
            Self::Answered(other) => write!(f, "answered {other:?}"),
            Self::NotReady(bootstrap) => write!(f, "a standby {bootstrap}"),
            Self::Holds { held, next } => write!(
                f,
                "it holds the writes before {held:?}, its primary those before {next:?}"
            ),
            Self::Met { met, epoch } => write!(f, "it met epoch {met}, its primary is of {epoch}"),
        }
    }
}

impl Error for StandbyError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Persist(error) => Some(error),
            Self::Key(error) => Some(error),
            Self::Net(error) => Some(error),
            Self::Tls(error) => Some(error),
            Self::Io(error) | Self::Went(error) | Self::Silent(_, error) => Some(error),
            _ => None,
        }
    }
}

impl From<PersistError> for StandbyError {
    fn from(error: PersistError) -> Self {
        Self::Persist(error)
    }
}
