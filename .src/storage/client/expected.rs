//! The answer each operation expects of a Storage node, or why there was
//! none ([`super::StorageClient`]).

use super::super::act::ActRecord;
use super::super::crossing::CrossingRecord;
use super::super::hop::HopRecord;
use super::super::instance::InstanceRecord;
use super::super::membership::MemberRecord;
use super::super::operator_state::{ScopePauseRecord, SubscriptionStateRecord};
use super::super::record::Claim;
use super::super::secret::SecretEntry;
use super::super::wire::{Answer, Request};
use super::StorageClient;
use crate::PersistError;
use crate::storage::Durable;
use crate::storage::TurnRead;
use crate::storage::{
    DeadEntry, KeptAudit, SecretRecord, XmipJourneyEntryRecord, XmipJourneyRecord, XmipKeptJourney,
};

/// A replay's result, kept by the Storage node.
pub(super) fn replayed(answer: Answer) -> Result<super::super::Replayed, Answer> {
    match answer {
        Answer::Replayed(replayed) => Ok(replayed),
        other => Err(other),
    }
}

/// A stream's descriptor, including a kept audit stream.
pub(super) fn stream(answer: Answer) -> Result<Option<super::super::XmipStreamRecord>, Answer> {
    match answer {
        Answer::Stream(stream) => Ok(stream),
        other => Err(other),
    }
}

/// A kept audit chunk's bytes.
pub(super) fn bytes(answer: Answer) -> Result<Option<Vec<u8>>, Answer> {
    match answer {
        Answer::Bytes(bytes) => Ok(bytes),
        other => Err(other),
    }
}

/// The scopes paused on a node.
pub(super) fn scope_pauses(answer: Answer) -> Result<Vec<ScopePauseRecord>, Answer> {
    match answer {
        Answer::ScopePauses(paused) => Ok(paused),
        other => Err(other),
    }
}

/// A Subscription's standing, or none.
pub(super) fn subscription_state(
    answer: Answer,
) -> Result<Option<SubscriptionStateRecord>, Answer> {
    match answer {
        Answer::SubscriptionState(state) => Ok(state),
        other => Err(other),
    }
}

/// A full lifecycle population, independently of any recent Instance window.
pub(super) fn population(
    answer: Answer,
) -> Result<Option<super::super::ProcessPopulation>, Answer> {
    match answer {
        Answer::ProcessPopulation(population) => Ok(population.map(|population| *population)),
        other => Err(other),
    }
}

/// The indexed failed queue the caller asked for.
pub(super) fn failed_queue(answer: Answer) -> Result<super::super::FailedQueue, Answer> {
    match answer {
        Answer::FailedQueue(queue) => Ok(queue),
        other => Err(other),
    }
}

/// The indexed due queue the caller asked for.
pub(super) fn due_queue(answer: Answer) -> Result<super::super::DueQueue, Answer> {
    match answer {
        Answer::DueQueue(queue) => Ok(queue),
        other => Err(other),
    }
}

/// The Dead Message Queue the caller asked for.
pub(super) fn dead_queue(answer: Answer) -> Result<super::super::DeadQueue, Answer> {
    match answer {
        Answer::DeadQueue(queue) => Ok(queue),
        other => Err(other),
    }
}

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

pub(super) fn reserved(answer: Answer) -> Result<crate::storage::Reservation, Answer> {
    use crate::storage::Reservation;
    match answer {
        Answer::Claim(Some(grant)) => Ok(Reservation::Granted(grant)),
        Answer::Remaining(nanos) => Ok(Reservation::Busy(std::time::Duration::from_nanos(nanos))),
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

/// The debugger as it stands.
pub(super) fn debugging(answer: Answer) -> Result<debugger::Standing, Answer> {
    match answer {
        Answer::Debugger(standing) => Ok(*standing),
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

pub(super) fn dead_entry(answer: Answer) -> Result<DeadEntry, Answer> {
    match answer {
        Answer::Dead(dead) => Ok(dead),
        other => Err(other),
    }
}

pub(super) fn journey(answer: Answer) -> Result<Option<XmipJourneyRecord>, Answer> {
    match answer {
        Answer::Journey(record) => Ok(record.map(|record| *record)),
        other => Err(other),
    }
}

pub(super) fn journey_standing(answer: Answer) -> Result<Option<XmipKeptJourney>, Answer> {
    match answer {
        Answer::JourneyStanding(record) => Ok(record.map(|record| *record)),
        other => Err(other),
    }
}

pub(super) fn journey_entry(answer: Answer) -> Result<Option<XmipJourneyEntryRecord>, Answer> {
    match answer {
        Answer::JourneyEntry(record) => Ok(record.map(|record| *record)),
        other => Err(other),
    }
}

pub(super) fn count(answer: Answer) -> Result<u32, Answer> {
    match answer {
        Answer::Count(count) => Ok(count),
        other => Err(other),
    }
}

pub(super) fn audit(answer: Answer) -> Result<Option<KeptAudit>, Answer> {
    match answer {
        Answer::Audit(entry) => Ok(entry.map(|entry| *entry)),
        other => Err(other),
    }
}

pub(super) fn secret(answer: Answer) -> Result<Option<SecretRecord>, Answer> {
    match answer {
        Answer::Secret(record) => Ok(record.map(|record| *record)),
        other => Err(other),
    }
}

pub(super) fn turn_read(answer: Answer) -> Result<TurnRead, Answer> {
    match answer {
        Answer::TurnRead(turn) => Ok(*turn),
        other => Err(other),
    }
}

impl StorageClient {
    pub(super) fn request<T>(
        &self,
        request: &Request,
        take: impl FnOnce(Answer) -> Result<T, Answer>,
    ) -> Result<T, PersistError> {
        expected(self.ask(request)?, take)
    }

    // Publication answers arrive only after the remote commit is durable.
    pub(super) fn published(
        &self,
        request: &Request,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        Ok((self.request(request, held)?, Durable::kept()))
    }
}
