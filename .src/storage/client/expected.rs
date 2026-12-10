//! The answer each operation expects of a Storage node, or why there was
//! none ([`super::StorageClient`]).

use super::super::act::ActRecord;
use super::super::crossing::CrossingRecord;
use super::super::hop::HopRecord;
use super::super::instance::InstanceRecord;
use super::super::membership::MemberRecord;
use super::super::record::Claim;
use super::super::secret::SecretEntry;
use super::super::wire::Answer;
use crate::PersistError;

/// The answer an operation expected, or why there was none.
pub(super) fn expected<T>(
    answer: Answer,
    take: impl FnOnce(Answer) -> Result<T, Answer>,
) -> Result<T, PersistError> {
    match answer {
        Answer::Refused(scope, reason) => Err(PersistError::Refused { scope, reason }),
        Answer::Failed(reason) => Err(PersistError::Failed { reason }),
        Answer::Superseded(latest, reason) => Err(PersistError::Superseded { latest, reason }),
        other => take(other).map_err(|other| PersistError::Record {
            reason: format!("a Storage node answered {other:?}"),
        }),
    }
}

pub(super) fn done(answer: Answer) -> Result<(), Answer> {
    match answer {
        Answer::Done => Ok(()),
        other => Err(other),
    }
}

pub(super) fn claimed(answer: Answer) -> Result<Option<Claim>, Answer> {
    match answer {
        Answer::Claim(claim) => Ok(claim),
        other => Err(other),
    }
}

pub(super) fn held(answer: Answer) -> Result<Vec<Claim>, Answer> {
    match answer {
        Answer::Claims(held) => Ok(held),
        other => Err(other),
    }
}

pub(super) fn yes(answer: Answer) -> Result<bool, Answer> {
    match answer {
        Answer::Yes(yes) => Ok(yes),
        other => Err(other),
    }
}

/// A Work Process Instance, where the Storage node keeps it.
pub(super) fn kept_instance(answer: Answer) -> Result<Option<InstanceRecord>, Answer> {
    match answer {
        Answer::Instance(record) => Ok(record.map(|record| *record)),
        other => Err(other),
    }
}

/// A step a Message took, where the Storage node keeps it.
pub(super) fn kept_hop(answer: Answer) -> Result<Option<HopRecord>, Answer> {
    match answer {
        Answer::Hop(record) => Ok(record.map(|record| *record)),
        other => Err(other),
    }
}

/// An operator's act, as the Storage node keeps it after asking or deciding
/// it.
pub(super) fn kept_act(answer: Answer) -> Result<ActRecord, Answer> {
    match answer {
        Answer::Act(act) => Ok(*act),
        other => Err(other),
    }
}

/// The acts read of a node.
pub(super) fn acts(answer: Answer) -> Result<Vec<ActRecord>, Answer> {
    match answer {
        Answer::Acts(acts) => Ok(acts),
        other => Err(other),
    }
}

/// The members now.
pub(super) fn members(answer: Answer) -> Result<Vec<MemberRecord>, Answer> {
    match answer {
        Answer::Members(members) => Ok(members),
        other => Err(other),
    }
}

/// The secrets kept, without their values.
pub(super) fn secrets(answer: Answer) -> Result<Vec<SecretEntry>, Answer> {
    match answer {
        Answer::Secrets(entries) => Ok(entries),
        other => Err(other),
    }
}

/// Every crossing record, in their order.
pub(super) fn crossings(answer: Answer) -> Result<Vec<CrossingRecord>, Answer> {
    match answer {
        Answer::Crossings(crossings) => Ok(crossings),
        other => Err(other),
    }
}

/// The identifiers of the records a query found.
pub(super) fn records(answer: Answer) -> Result<Vec<u128>, Answer> {
    match answer {
        Answer::Records(records) => Ok(records),
        other => Err(other),
    }
}
