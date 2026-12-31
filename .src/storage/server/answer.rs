//! What a Storage node answers each request on the wire: the one place an
//! operation on the wire becomes a call of the operations.

use std::sync::Arc;
use std::time::Duration;

use super::super::durable::Durable;
use super::super::hold::{Head, HeldQueue};
use super::super::record::Claim;
use super::super::standby::StorageNode;
use super::super::watch::Position;
use super::super::wire::{Answer, Request};
use super::super::{Reservation, XmipStorage};
use super::waiters::{Waiters, Waiting};
use crate::PersistError;
use xcore::clock::nanos_u64;

/// What `storage` answers `claim` asked ahead of its sync for `lease`
/// nanoseconds: the claim once readable, and, where it was taken, when it
/// is durable, which its server tells in a second frame ([`kept`]). Where it
/// was not taken, or the operation failed, one frame is all (ADR-0018,
/// amendment 2026-11-12).
pub(crate) fn ahead(
    storage: &dyn XmipStorage,
    claim: &Claim,
    lease: u64,
) -> (Answer, Option<Durable>) {
    let lease = Duration::from_nanos(lease);
    match storage.claim_ahead(claim.journey, &claim.holder, claim.token, lease) {
        Ok((Some(taken), durable)) => (Answer::Claim(Some(taken)), Some(durable)),
        Ok((None, _)) => (Answer::Claim(None), None),
        Err(error) => (refused(error), None),
    }
}

/// A claim asked ahead's second frame, once `durable` is told: durable
/// here, or why it is not.
pub(crate) fn kept(durable: &Durable) -> Answer {
    Answer::Kept(durable.wait().err().map(|why| why.to_string()))
}

/// What `storage` answers `request`: the one place an operation on the
/// wire becomes a call of the operations. A wait on queues is held among
/// `waiters` by its token, which an end asked over another connection ends
/// (`super::waiters`).
pub(crate) fn answer(storage: &dyn XmipStorage, request: Request, waiters: &Waiters) -> Answer {
    let answered = match request {
        Request::Wait(..) | Request::EndWait(_) => waits(storage, request, waiters),
        Request::ReceiveInput(input) => storage.receive_input(input).map(Answer::Yes),
        Request::PrepareChunk(piece, end) => {
            storage.prepare_chunk(piece, end).map(|()| Answer::Done)
        }
        Request::WriteChunk(chunk) => storage.write_chunk(&chunk).map(|()| Answer::Done),
        Request::ReadChunk(stream, index) => storage.read_chunk(stream, index).map(Answer::Chunk),
        Request::WriteMessage(message) => storage.write_message(&message).map(|()| Answer::Done),
        Request::ReadMessage(id) => storage
            .read_message(id)
            .map(|record| Answer::Message(record.map(Box::new))),
        Request::WriteJourney(journey) => storage.write_journey(&journey).map(|()| Answer::Done),
        Request::ReadJourney(id) => storage
            .read_journey(id)
            .map(|record| Answer::Journey(record.map(Box::new))),
        Request::ReadJourneyStanding(id) => storage
            .read_journey_standing(id)
            .map(|record| Answer::JourneyStanding(record.map(Box::new))),
        Request::ReadJourneyEntry(id, number) => storage
            .read_journey_entry(id, number)
            .map(|record| Answer::JourneyEntry(record.map(Box::new))),
        Request::Reserve(claim, lease) => {
            storage
                .reserve(claim, Duration::from_nanos(lease))
                .map(|decision| match decision {
                    Reservation::Granted(grant) => Answer::Claim(Some(grant)),
                    Reservation::Busy(left) => Answer::Remaining(nanos_u64(left)),
                })
        }
        Request::Claim(claim, lease) => storage
            .claim(
                claim.journey,
                &claim.holder,
                claim.token,
                Duration::from_nanos(lease),
            )
            .map(Answer::Claim),
        Request::Renew(claims, lease) => storage
            .renew(&claims, Duration::from_nanos(lease))
            .map(Answer::Claims),
        Request::ClaimRead(queue, at, claim, lease, instance) => storage
            .claim_read(
                queue,
                at,
                (claim.journey, &claim.holder, claim.token),
                Duration::from_nanos(lease),
                instance,
            )
            .map(Answer::Taken),
        Request::Release(claim) => storage.release(&claim).map(Answer::Yes),
        Request::HandOn(hand_on) => storage.hand_on(hand_on).map(|(yes, _)| Answer::Yes(yes)),
        Request::HandOnRead(hand_on, queues, most) => {
            storage
                .hand_on_read(hand_on, &queues, most)
                .map(|(yes, _, heads)| {
                    // Taken whatever became of the heads: without them the
                    // hand-on alone is answered.
                    match settled(heads) {
                        Ok(held) if yes && !held.is_empty() => Answer::Heads(held),
                        _ => Answer::Yes(yes),
                    }
                })
        }
        Request::Turn(turn) => storage.commit_turn(turn, None).map(Answer::Yes),
        Request::ReadInstance(id) => storage
            .read_instance(id)
            .map(|record| Answer::Instance(record.map(Box::new))),
        Request::ReadTurn(keys, journey) => storage
            .read_turn(&keys, journey)
            .map(|turn| Answer::TurnRead(Box::new(turn))),
        Request::ReadInstanceFor(keys, fallback) => storage
            .read_instance_for(&keys, fallback)
            .map(|(id, record)| Answer::InstanceFor(id, record.map(Box::new))),
        Request::ReadInstanceKey(id) => storage
            .read_instance_key(id)
            .map(|found| Answer::Records(found.into_iter().collect())),
        Request::ReadProcessPopulation(definition, day) => storage
            .read_process_population(definition, day)
            .map(|population| Answer::ProcessPopulation(population.map(Box::new))),
        Request::IndexProcessLife(records, finish) => storage
            .index_process_life(&records, finish)
            .map(Answer::Yes),
        Request::ReadCheckpoint(key) => storage.read_checkpoint(key).map(Answer::Bytes),
        Request::ReadHop(id) => storage
            .read_hop(id)
            .map(|record| Answer::Hop(record.map(Box::new))),
        Request::WriteAudit(entry) => storage.write_audit(&entry).map(|()| Answer::Done),
        Request::KeepAudit(most, chunk) => storage
            .keep_audit(most, usize::try_from(chunk).unwrap_or(usize::MAX))
            .map(Answer::Count),
        Request::ReadKeptAudit(id) => storage
            .read_kept_audit(id)
            .map(|entry| Answer::Audit(entry.map(Box::new))),
        request @ (Request::WriteScopePause(_)
        | Request::ReadScopePauses(_)
        | Request::RemoveScopePause(_)
        | Request::WriteSubscriptionState(_)
        | Request::ReadSubscriptionState(_)
        | Request::WriteSecret(_)
        | Request::ReadSecret(_)
        | Request::ListSecrets
        | Request::WriteMember(_)
        | Request::ReadMembers
        | Request::ChangeDebugger(_)
        | Request::ReadDebugger(_)
        | Request::AskAct(_)
        | Request::DecideAct(..)
        | Request::ReadActs(..)) => administered(storage, request),
        // Answered once durable here: the client's caller acknowledges on it.
        Request::StageRecord(parent, chunk) => {
            storage.stage_record(parent, chunk).map(|()| Answer::Done)
        }
        Request::PublishInline(parent, children, records) => storage
            .publish_inline(parent, children, records)
            .and_then(|(held, durable)| durable.wait().map(|()| Answer::Claims(held))),
        Request::TurnInline(turn, records) => {
            storage.commit_turn(turn, Some(records)).map(Answer::Yes)
        }
        Request::Prepare(parent, index, child, chunk) => storage
            .prepare_child(parent, index, *child, chunk)
            .map(|()| Answer::Done),
        Request::Seal(parent, count) => storage.seal_children(parent, count).map(|()| Answer::Done),
        Request::HasPublication(id) => storage.has_publication(id).map(Answer::Yes),
        Request::ReleaseThrough(parent) => storage.release_through(parent).map(Answer::Yes),
        Request::ReleasePage => storage.release_children().map(Answer::Yes),
        Request::RenewRecords(parent) => storage.renew_records(parent).map(|()| Answer::Done),
        Request::DiscardRecord(parent, stream) => storage
            .discard_record(parent, stream)
            .map(|()| Answer::Done),
        Request::PublishRecords(parent, children, streams) => storage
            .publish_records(parent, children, streams)
            .and_then(|(held, durable)| durable.wait().map(|()| Answer::Claims(held))),
        Request::PublishBatch(parent, children) => storage
            .publish_batch(parent, children)
            .and_then(|(held, durable)| durable.wait().map(|()| Answer::Claims(held))),
        Request::PublishInputs(inputs) => storage
            .publish_inputs(inputs)
            .and_then(|(held, durable)| durable.wait().map(|()| Answer::Claims(held))),
        Request::PublishSource(source, digest, input, publication) => storage
            .publish_source(source, digest, input, *publication)
            .and_then(|(held, durable)| {
                durable
                    .wait()
                    .map(|()| held.map_or(Answer::Done, Answer::Claims))
            }),
        Request::Publish(publication) => storage
            .publish(*publication)
            .and_then(|(held, durable)| durable.wait().map(|()| Answer::Claims(held))),
        request @ (Request::ReadHeld(..)
        | Request::ReadHead(..)
        | Request::ReadHeads(..)
        | Request::ReadClaimed(..)
        | Request::ReadDue(..)
        | Request::ReadFailed(..)
        | Request::ReadDead(..)
        | Request::ReadDeadMessage(..)) => queued(storage, request),
        Request::Replay(replay) => storage.replay(&replay).map(Answer::Replayed),
        Request::Query(query) => storage.query(&query).map(Answer::Records),
        Request::WriteStream(last, stream) => {
            storage.write_stream(&last, &stream).map(|()| Answer::Done)
        }
        Request::ReadStream(id) => storage.read_stream(id).map(Answer::Stream),
        // Answered once written, not once durable, as a chunk is.
        Request::WriteCrossings(crossings) => {
            storage.write_crossings(&crossings).map(|()| Answer::Done)
        }
        Request::TurnSummary(location, delivered) => storage
            .turn_summary(&location, delivered)
            .map(Answer::Bytes),
        Request::ReadCrossings => storage.read_crossings().map(Answer::Crossings),
        Request::ReadKeptAuditStream(id, stream) => storage
            .read_kept_audit_stream(id, stream)
            .map(Answer::Stream),
        Request::ReadKeptAuditChunk(id, stream, index) => storage
            .read_kept_audit_chunk(id, stream, index)
            .map(Answer::Bytes),
        Request::ArchivedAudit(writer) => storage
            .archived_audit(&writer)
            .map(|head| Answer::Bytes(head.map(|head| head.bytes().to_vec()))),
        // The server's own to answer, never an operation's (`serve`).
        Request::Standing | Request::Follow(..) | Request::Standbys => Err(PersistError::Failed {
            reason: "a Storage node's standing is its server's to answer".to_string(),
        }),
        // Answered in two frames, its server's to send ([`ahead`]).
        Request::ClaimAhead(..) => Err(PersistError::Failed {
            reason: "a claim asked ahead is answered by its server, in two frames".to_string(),
        }),
    };
    answered.unwrap_or_else(refused)
}

/// What `storage` answers `request`, an operation on the administration
/// database: what an operator paused, its secrets, the cluster's membership,
/// the debugger and the operator's acts.
fn administered(storage: &dyn XmipStorage, request: Request) -> Result<Answer, PersistError> {
    match request {
        Request::WriteScopePause(pause) => storage.write_scope_pause(&pause).map(|()| Answer::Done),
        Request::ReadScopePauses(node) => storage.read_scope_pauses(&node).map(Answer::ScopePauses),
        Request::RemoveScopePause(pause) => {
            storage.remove_scope_pause(pause).map(|()| Answer::Done)
        }
        Request::WriteSubscriptionState(state) => storage
            .write_subscription_state(&state)
            .map(|()| Answer::Done),
        Request::ReadSubscriptionState(id) => storage
            .read_subscription_state(id)
            .map(Answer::SubscriptionState),
        Request::WriteSecret(secret) => storage.write_secret(&secret).map(|()| Answer::Done),
        Request::ReadSecret(name) => storage
            .read_secret(&name)
            .map(|secret| Answer::Secret(secret.map(Box::new))),
        Request::ListSecrets => storage.list_secrets().map(Answer::Secrets),
        Request::WriteMember(member) => storage.write_member(&member).map(|()| Answer::Done),
        Request::ReadMembers => storage.read_members().map(Answer::Members),
        Request::ChangeDebugger(change) => storage.change_debugger(&change).map(Answer::Yes),
        Request::ReadDebugger(read) => storage
            .read_debugger(&read)
            .map(|standing| Answer::Debugger(Box::new(standing))),
        Request::AskAct(act) => storage.ask_act(&act).map(|a| Answer::Act(Box::new(a))),
        Request::DecideAct(act, outcome, said) => storage
            .decide_act(act, (outcome, &said))
            .map(|decided| Answer::Act(Box::new(decided))),
        Request::ReadActs(node, after, most, open) => storage
            .read_acts(&node, (after, most), open)
            .map(Answer::Acts),
        other => Err(PersistError::Failed {
            reason: format!(
                "{} is no operation on the administration database",
                other.operation().1
            ),
        }),
    }
}

/// What `heads` hold, once the write that last moved each is durable here.
fn settled(heads: Vec<Head>) -> Result<Vec<HeldQueue>, PersistError> {
    heads
        .into_iter()
        .map(|head| {
            head.moving.map_or(Ok(()), |moving| moving.wait())?;
            Ok(head.held)
        })
        .collect()
}

/// What `storage` answers `request`, a read of a queue: what it holds, its
/// head, what is claimed, due, failed or dead in it.
fn queued(storage: &dyn XmipStorage, request: Request) -> Result<Answer, PersistError> {
    match request {
        Request::ReadHeads(queues, most) => {
            settled(storage.read_heads(&queues, most)?).map(Answer::Heads)
        }
        Request::ReadHeld(queue, from, most) => {
            storage.read_held(queue, from, most).map(Answer::Held)
        }
        // Answered once the write that last moved the head is durable here:
        // the client's caller lets its far end see the next on it.
        Request::ReadHead(queue, most) => storage.read_head(queue, most).and_then(|head| {
            head.moving
                .map_or(Ok(()), |moving| moving.wait())
                .map(|()| Answer::Held(head.held))
        }),
        Request::ReadClaimed(queue, at, journey) => storage
            .read_claimed(queue, at, journey)
            .map(|claimed| Answer::Claimed(Box::new(claimed))),
        Request::ReadDue(queue, part, from, most) => storage
            .read_due(queue, part, from, most)
            .map(Answer::DueQueue),
        Request::ReadFailed(queue, from, most) => storage
            .read_failed(queue, from, most)
            .map(Answer::FailedQueue),
        Request::ReadDead(queue, from, most) => {
            storage.read_dead(queue, from, most).map(Answer::DeadQueue)
        }
        Request::ReadDeadMessage(queue, message) => {
            storage.read_dead_message(queue, message).map(Answer::Dead)
        }
        other => Err(PersistError::Failed {
            reason: format!("{} is no read of a queue", other.operation().1),
        }),
    }
}

/// What an operation that failed answers: a record that failed its tag,
/// a standby's refusal, a start superseded, or the failure in words.
fn refused(error: PersistError) -> Answer {
    match error {
        PersistError::Refused { scope, reason } => Answer::Refused(scope, reason),
        PersistError::Standby { reason } => Answer::Standby(reason),
        PersistError::Superseded { latest, reason } => Answer::Superseded(latest, reason),
        other => Answer::Failed(other.to_string()),
    }
}

/// A wait `request` names held among `waiters` by its token, or the one an
/// end names ended (`super::waiters`).
fn waits(
    storage: &dyn XmipStorage,
    request: Request,
    waiters: &Waiters,
) -> Result<Answer, PersistError> {
    match request {
        Request::Wait(token, holder, seen, bound, due) => waited(
            storage,
            (&seen, Duration::from_nanos(bound), due),
            &waiters.waiting(token, &holder),
        ),
        Request::EndWait(token) => {
            waiters.end(token);
            Ok(Answer::Done)
        }
        _ => Err(PersistError::Failed {
            reason: "no wait was asked".to_string(),
        }),
    }
}

/// A wait that names nothing: answered as `node`, or the one Storage node
/// there is, serves, and refused as a standby's where it does not within
/// `bound` or the server's most (`XmipStorage::serving`).
pub(crate) fn serving(
    node: Option<&Arc<StorageNode>>,
    bound: u64,
    waiting: &Waiting<'_>,
) -> Answer {
    let most = Duration::from_nanos(bound).min(waiting.most);
    match node {
        Some(node) if !node.serves_within(most, &waiting.waiter) => Answer::Standby(node.said()),
        _ => Answer::Moved(Vec::new()),
    }
}

/// `seen` waited on in `storage` for at most `bound`, or the server's most,
/// as `waiting`, answered with up to `due` of what is due in each queue that
/// moved: what moved, none where nothing did, or a refusal as a standby's —
/// the next Storage node asked at once — where its server's stop ended it
/// with nothing.
fn waited(
    storage: &dyn XmipStorage,
    (seen, bound, due): (&[Position], Duration, u32),
    waiting: &Waiting<'_>,
) -> Result<Answer, PersistError> {
    let moved = storage.wait_queues(seen, (bound.min(waiting.most), due), &waiting.waiter)?;
    if moved.is_empty() && waiting.stopping() {
        return Err(PersistError::Standby {
            reason: "this Storage node is stopping".to_string(),
        });
    }
    Ok(Answer::Moved(moved))
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::fixture::crowd::{QUEUE, node, published};
    use crate::storage::Moved;

    const SEEN: [Position; 1] = [Position::queue(QUEUE, 0)];

    /// A wait on [`QUEUE`], seen empty, asked with `token`, for no holder,
    /// answered with what is due in it.
    fn wait(token: u128) -> Request {
        Request::wait((token, None), &SEEN, (Duration::from_secs(60), 64))
    }

    #[test]
    fn a_wait_its_stopping_server_ends_is_refused_as_a_standby_and_one_that_moved_answered() {
        let (node, _) = node();
        let waiters = Waiters::default();
        waiters.stop();
        let refused = answer(&node, wait(1), &waiters);
        assert!(
            matches!(&refused, Answer::Standby(said) if said.contains("stopping")),
            "{refused:?}"
        );
        published(&node, 1..2);
        let Answer::Moved(moved) = answer(&node, wait(2), &waiters) else {
            panic!("no wait's answer");
        };
        let [Moved { position, due }] = moved.as_slice() else {
            panic!("{moved:?}");
        };
        assert_eq!(*position, Position::queue(QUEUE, 1));
        let due = due.as_ref().expect("what is due, with the wait's answer");
        assert_eq!(due.held.len(), 1, "the Message published");
    }

    #[test]
    fn a_wait_ended_by_its_token_is_answered_with_none_and_none_is_held_past_its_most() {
        let (node, _) = node();
        let waiters = Waiters::default();
        assert_eq!(
            answer(&node, Request::EndWait(7), &waiters),
            Answer::Done,
            "an end that came first"
        );
        let ended = answer(&node, wait(7), &waiters);
        assert_eq!(ended, Answer::Moved(Vec::new()));
        waiters.hold(Duration::from_millis(20));
        let held = Instant::now();
        let capped = answer(&node, wait(8), &waiters);
        assert_eq!(capped, Answer::Moved(Vec::new()));
        assert!(held.elapsed() < Duration::from_secs(30), "held its most");
    }
}
