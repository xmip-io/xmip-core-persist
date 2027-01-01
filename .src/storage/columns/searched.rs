//! The searchable tables, each the record it keeps (`super`): which kind of
//! record in which database is one, and its row read from it, or stamped as
//! it is written.

use debugger::{Activation, Breakpoint, XmipPausedJourney};

use super::super::act::{ACT, ActRecord};
use super::super::audited::{KEPT_AUDIT_STREAMS, XmipKeptStream};
use super::super::commit::{DEAD, HELD, JOURNEY, JOURNEY_ENTRY, JOURNEY_STANDING, MESSAGE};
use super::super::crossing::{CROSSING, CrossingRecord};
use super::super::dead::Dead;
use super::super::debugging::{BREAKPOINT, DEBUGGER, PAUSED_JOURNEY};
use super::super::failed::{FAILED, Failed};
use super::super::hold::Held;
use super::super::hop::{HOP, HopRecord};
use super::super::instance::{INSTANCE, InstanceRecord};
use super::super::journey::XmipJourneyStandingRecord;
use super::super::kept_audit::KeptAudit;
use super::super::membership::{MEMBERSHIP, MemberRecord};
use super::super::operator_state::{SCOPE_PAUSE, ScopePauseRecord};
use super::super::record::{XmipJourneyEntryRecord, XmipJourneyRecord, XmipMessageRecord};
use super::super::row::{Columned, Row};
use super::super::schema::Database;
use super::super::secret::{KeptSecret, SECRET};
use super::KEPT_AUDIT;
use crate::PersistError;

/// The searchable tables, each the record it keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Searched {
    Journey,
    JourneyEntry,
    JourneyStanding,
    Message,
    Held,
    Dead,
    Failed,
    Audit,
    AuditStream,
    ScopePause,
    Secret,
    Membership,
    Act,
    Instance,
    Hop,
    Crossing,
    Debugger,
    Breakpoint,
    PausedJourney,
}

impl Searched {
    /// The table records of `kind` in `database` are, where it is one.
    pub(super) fn of(database: Database, kind: &str) -> Option<Self> {
        Some(match (database, kind) {
            (Database::Runtime, INSTANCE) => Self::Instance,
            (Database::Runtime, HOP) => Self::Hop,
            (Database::Runtime, JOURNEY) => Self::Journey,
            (Database::Runtime, JOURNEY_ENTRY) => Self::JourneyEntry,
            (Database::Runtime, JOURNEY_STANDING) => Self::JourneyStanding,
            (Database::Runtime, MESSAGE) => Self::Message,
            (Database::Runtime, HELD) => Self::Held,
            (Database::Runtime, DEAD) => Self::Dead,
            (Database::Runtime, FAILED) => Self::Failed,
            (Database::Runtime, CROSSING) => Self::Crossing,
            (Database::Audit, KEPT_AUDIT) => Self::Audit,
            (Database::Audit, KEPT_AUDIT_STREAMS) => Self::AuditStream,
            (Database::Administration, SCOPE_PAUSE) => Self::ScopePause,
            (Database::Administration, SECRET) => Self::Secret,
            (Database::Administration, MEMBERSHIP) => Self::Membership,
            (Database::Administration, ACT) => Self::Act,
            (Database::Administration, DEBUGGER) => Self::Debugger,
            (Database::Administration, BREAKPOINT) => Self::Breakpoint,
            (Database::Administration, PAUSED_JOURNEY) => Self::PausedJourney,
            _ => return None,
        })
    }

    pub(super) const fn table(self) -> &'static str {
        match self {
            Self::Journey => "journey",
            Self::JourneyEntry => "journey_entry",
            Self::JourneyStanding => "journey_standing",
            Self::Message => "message",
            Self::Held => "held",
            Self::Dead => "dead_message",
            Self::Failed => "failed_message",
            Self::Audit => "audit",
            Self::AuditStream => "audit_stream",
            Self::ScopePause => SCOPE_PAUSE,
            Self::Secret => "secret",
            Self::Membership => MEMBERSHIP,
            Self::Act => ACT,
            Self::Instance => "process_instance",
            Self::Hop => "journey_hop",
            Self::Crossing => CROSSING,
            Self::Debugger => DEBUGGER,
            Self::Breakpoint => BREAKPOINT,
            Self::PausedJourney => PAUSED_JOURNEY,
        }
    }

    /// What `read` makes of the row and the identifier of the record `bytes`
    /// hold, as it was kept.
    pub(super) fn row<R>(
        self,
        bytes: &[u8],
        read: impl FnOnce(&Row<'_>, u128) -> R,
    ) -> Result<R, PersistError> {
        match self {
            Self::Journey => row::<XmipJourneyRecord, R>(bytes, read),
            Self::JourneyEntry => row::<XmipJourneyEntryRecord, R>(bytes, read),
            Self::JourneyStanding => row::<XmipJourneyStandingRecord, R>(bytes, read),
            Self::Message => row::<XmipMessageRecord, R>(bytes, read),
            Self::Held => row::<Held, R>(bytes, read),
            Self::Dead => row::<Dead, R>(bytes, read),
            Self::Failed => row::<Failed, R>(bytes, read),
            Self::Audit => row::<KeptAudit, R>(bytes, read),
            Self::AuditStream => row::<XmipKeptStream, R>(bytes, read),
            Self::ScopePause => row::<ScopePauseRecord, R>(bytes, read),
            Self::Secret => row::<KeptSecret, R>(bytes, read),
            Self::Membership => row::<MemberRecord, R>(bytes, read),
            Self::Act => row::<ActRecord, R>(bytes, read),
            Self::Instance => row::<InstanceRecord, R>(bytes, read),
            Self::Hop => row::<HopRecord, R>(bytes, read),
            Self::Crossing => row::<CrossingRecord, R>(bytes, read),
            Self::Debugger => row::<Activation, R>(bytes, read),
            Self::Breakpoint => row::<Breakpoint, R>(bytes, read),
            Self::PausedJourney => row::<XmipPausedJourney, R>(bytes, read),
        }
    }

    /// `bytes` stamped at `now` over `before`: the bytes to keep, and what
    /// `read` makes of the row and the identifier.
    pub(super) fn stamped<R>(
        self,
        bytes: &[u8],
        before: Option<&[u8]>,
        now: u64,
        read: impl FnOnce(&Row<'_>, u128) -> R,
    ) -> Result<(Vec<u8>, R), PersistError> {
        match self {
            Self::Journey => stamp::<XmipJourneyRecord, R>(bytes, before, now, read),
            Self::JourneyEntry => stamp::<XmipJourneyEntryRecord, R>(bytes, before, now, read),
            Self::JourneyStanding => {
                stamp::<XmipJourneyStandingRecord, R>(bytes, before, now, read)
            }
            Self::Message => stamp::<XmipMessageRecord, R>(bytes, before, now, read),
            Self::Held => stamp::<Held, R>(bytes, before, now, read),
            Self::Dead => stamp::<Dead, R>(bytes, before, now, read),
            Self::Failed => stamp::<Failed, R>(bytes, before, now, read),
            Self::Audit => stamp::<KeptAudit, R>(bytes, before, now, read),
            Self::AuditStream => stamp::<XmipKeptStream, R>(bytes, before, now, read),
            Self::ScopePause => stamp::<ScopePauseRecord, R>(bytes, before, now, read),
            Self::Secret => stamp::<KeptSecret, R>(bytes, before, now, read),
            Self::Membership => stamp::<MemberRecord, R>(bytes, before, now, read),
            Self::Act => stamp::<ActRecord, R>(bytes, before, now, read),
            Self::Instance => stamp::<InstanceRecord, R>(bytes, before, now, read),
            Self::Hop => stamp::<HopRecord, R>(bytes, before, now, read),
            Self::Crossing => stamp::<CrossingRecord, R>(bytes, before, now, read),
            Self::Debugger => stamp::<Activation, R>(bytes, before, now, read),
            Self::Breakpoint => stamp::<Breakpoint, R>(bytes, before, now, read),
            Self::PausedJourney => stamp::<XmipPausedJourney, R>(bytes, before, now, read),
        }
    }
}

fn row<T: Columned, R>(
    bytes: &[u8],
    read: impl FnOnce(&Row<'_>, u128) -> R,
) -> Result<R, PersistError> {
    let record = T::from_bytes(bytes)?;
    Ok(read(&record.row(), record.id()))
}

fn stamp<T: Columned, R>(
    bytes: &[u8],
    before: Option<&[u8]>,
    now: u64,
    read: impl FnOnce(&Row<'_>, u128) -> R,
) -> Result<(Vec<u8>, R), PersistError> {
    let mut record = T::from_bytes(bytes)?;
    let before = before.map(T::from_bytes).transpose()?;
    let (bytes, row, id) = lay(&mut record, before.as_ref(), now);
    Ok((bytes, read(&row, id)))
}

/// `record` stamped at `now` over `before`, the record it replaces: the
/// bytes to keep, the row, and the identifier — once, whether it was read
/// from its bytes or made new as it is (`super::Columns::laid`).
pub(super) fn lay<'a, T: Columned>(
    record: &'a mut T,
    before: Option<&T>,
    now: u64,
) -> (Vec<u8>, Row<'a>, u128) {
    record.stamp(now, before);
    (record.bytes(), record.row(), record.id())
}
