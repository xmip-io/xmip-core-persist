//! Why a primary's handing on to a standby, or a standby's following of its
//! primary, ended ([`StandbyError`]): one type for both sides of `super`,
//! in the words each said before it was a type (2026-12-09).

use std::error::Error;
use std::fmt;
use std::io;
use std::time::Duration;

use net::NetError;
use secret::SecretError;
use tls::TlsError;

use super::super::wire::Answer;
use super::copies::{Behind, DATABASES};
use crate::PersistError;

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
