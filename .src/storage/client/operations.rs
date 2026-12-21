//! Each of Xmip Storage's operations as a node asks it of a Storage node:
//! its request, and the answer it expects ([`super::StorageClient`]).

use std::sync::Arc;
use std::time::Duration;

use xcore::{AuditId, JourneyId, MessageId, SecretName, StreamId};

use super::super::XmipStorage;
use super::super::act::{ActOutcome, ActRecord};
use super::super::audit_entry::AuditEntry;
use super::super::claimed::Claimed;
use super::super::crossing::CrossingRecord;
use super::super::dead::{DeadEntry, DeadQueue, Replay, Replayed};
use super::super::due::{DuePart, DueQueue};
use super::super::durable::Durable;
use super::super::failed::FailedQueue;
use super::super::hand_on::HandOn;
use super::super::hold::{Head, HeldQueue};
use super::super::hop::HopRecord;
use super::super::instance::{InstanceRecord, Turn};
use super::super::kept_audit::KeptAudit;
use super::super::membership::MemberRecord;
use super::super::publication::Publication;
use super::super::query::Query;
use super::super::record::{
    AdministrationKind, AdministrationRecord, Claim, JourneyRecord, MessageRecord, StreamChunk,
};
use super::super::secret::{SecretEntry, SecretRecord};
use super::super::stream::StreamRecord;
use super::super::watch::{Moved, Position, Waiter};
use super::super::wire::{Answer, Request};
use super::StorageClient;
use super::expected::{
    acts, claimed, crossings, done, expected, held, kept_act, kept_hop, kept_instance, members,
    records, secrets, yes,
};
use crate::PersistError;

impl XmipStorage for StorageClient {
    fn claim_read(
        &self,
        queue: u128,
        at: u64,
        claim: (JourneyId, &str, u128),
        lease: Duration,
        instance: Option<u128>,
    ) -> Result<Option<Box<super::super::Taken>>, PersistError> {
        self.take_read(queue, at, claim, lease, instance)
    }

    fn pinned(&self) -> Option<Arc<dyn XmipStorage>> {
        self.pinned_client()
            .map(|pinned| Arc::new(pinned) as Arc<dyn XmipStorage>)
    }

    fn prepare_chunk(
        &self,
        piece: StreamChunk,
        end: Option<StreamRecord>,
    ) -> Result<(), PersistError> {
        expected(self.ask(&Request::PrepareChunk(piece, end))?, done)
    }

    fn write_chunk(&self, chunk: &StreamChunk) -> Result<(), PersistError> {
        expected(self.ask(&Request::WriteChunk(chunk.clone()))?, done)
    }

    fn read_chunk(
        &self,
        stream: StreamId,
        index: u32,
    ) -> Result<Option<StreamChunk>, PersistError> {
        self.chunk(stream, index)
    }

    fn write_stream(&self, last: &StreamChunk, stream: &StreamRecord) -> Result<(), PersistError> {
        expected(
            self.ask(&Request::WriteStream(last.clone(), *stream))?,
            done,
        )
    }

    fn read_stream(&self, stream: StreamId) -> Result<Option<StreamRecord>, PersistError> {
        self.stream(stream)
    }

    fn write_message(&self, message: &MessageRecord) -> Result<(), PersistError> {
        expected(self.ask(&Request::WriteMessage(message.clone()))?, done)
    }

    fn read_message(&self, message: MessageId) -> Result<Option<MessageRecord>, PersistError> {
        self.message(message)
    }

    fn write_journey(&self, journey: &JourneyRecord) -> Result<(), PersistError> {
        expected(self.ask(&Request::WriteJourney(journey.clone()))?, done)
    }

    /// Answered by the Storage node once durable there.
    fn publish(&self, publication: Publication) -> Result<(Vec<Claim>, Durable), PersistError> {
        let held = expected(self.ask(&Request::Publish(Box::new(publication)))?, held)?;
        Ok((held, Durable::kept()))
    }

    fn publish_batch(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        let held = expected(self.ask(&Request::PublishBatch(parent, children))?, held)?;
        Ok((held, Durable::kept()))
    }

    fn stage_record(&self, parent: MessageId, chunk: StreamChunk) -> Result<(), PersistError> {
        expected(self.ask(&Request::StageRecord(parent, chunk))?, done)
    }

    fn publish_inline(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
        records: Vec<StreamChunk>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        Ok((
            expected(
                self.ask(&Request::PublishInline(parent, children, records))?,
                held,
            )?,
            Durable::kept(),
        ))
    }

    fn turn_inline(&self, turn: &Turn, records: Vec<StreamChunk>) -> Result<bool, PersistError> {
        self.commit_turn(Box::new(turn.clone()), Some(records))
    }

    fn prepare_child(
        &self,
        parent: MessageId,
        index: u64,
        child: Publication,
        chunk: StreamChunk,
    ) -> Result<(), PersistError> {
        expected(
            self.ask(&Request::Prepare(parent, index, Box::new(child), chunk))?,
            done,
        )
    }
    fn seal_children(&self, parent: MessageId, count: u64) -> Result<(), PersistError> {
        expected(self.ask(&Request::Seal(parent, count))?, done)
    }
    fn release_children(&self) -> Result<bool, PersistError> {
        expected(self.ask(&Request::ReleasePage)?, yes)
    }

    /// Advance one FIFO page and report whether this parent still waits.
    fn release_through(&self, parent: MessageId) -> Result<bool, PersistError> {
        expected(self.ask(&Request::ReleaseThrough(parent))?, yes)
    }

    fn renew_records(&self, parent: MessageId) -> Result<(), PersistError> {
        expected(self.ask(&Request::RenewRecords(parent))?, done)
    }

    fn discard_record(&self, parent: MessageId, stream: StreamId) -> Result<(), PersistError> {
        expected(self.ask(&Request::DiscardRecord(parent, stream))?, done)
    }

    fn publish_records(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
        streams: Vec<u128>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        let request = Request::PublishRecords(parent, children, streams);
        Ok((expected(self.ask(&request)?, held)?, Durable::kept()))
    }

    fn read_held(&self, queue: u128, from: u64, most: u32) -> Result<HeldQueue, PersistError> {
        self.places(queue, (from, most))
    }

    fn read_head(&self, queue: u128, most: u32) -> Result<Head, PersistError> {
        self.head(queue, most)
    }

    fn read_heads(&self, queues: &[u128], most: u32) -> Result<Vec<Head>, PersistError> {
        self.heads(queues, most)
    }

    fn read_claimed(&self, q: u128, at: u64, j: JourneyId) -> Result<Claimed, PersistError> {
        self.claimed(q, at, j)
    }

    fn read_failed(&self, queue: u128, from: u64, most: u32) -> Result<FailedQueue, PersistError> {
        expected(
            self.ask(&Request::ReadFailed(queue, from, most))?,
            super::expected::failed_queue,
        )
    }

    fn read_due(
        &self,
        q: u128,
        p: DuePart,
        f: (u64, u64),
        m: u32,
    ) -> Result<DueQueue, PersistError> {
        expected(
            self.ask(&Request::ReadDue(q, p, f, m))?,
            super::expected::due_queue,
        )
    }

    fn wait_queues(
        &self,
        seen: &[Position],
        asked: (Duration, u32),
        waiter: &Arc<Waiter>,
    ) -> Result<Vec<Moved>, PersistError> {
        self.waited(seen, asked, waiter)
    }

    fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue, PersistError> {
        expected(
            self.ask(&Request::ReadDead(queue, from, most))?,
            super::expected::dead_queue,
        )
    }

    fn read_dead_message(
        &self,
        queue: u128,
        message: MessageId,
    ) -> Result<DeadEntry, PersistError> {
        expected(
            self.ask(&Request::ReadDeadMessage(queue, message))?,
            |answer| match answer {
                Answer::Dead(dead) => Ok(dead),
                other => Err(other),
            },
        )
    }

    fn replay(&self, replay: &Replay) -> Result<Replayed, PersistError> {
        expected(
            self.ask(&Request::Replay(Box::new(replay.clone())))?,
            super::expected::replayed,
        )
    }

    fn read_journey(&self, journey: JourneyId) -> Result<Option<JourneyRecord>, PersistError> {
        expected(
            self.ask(&Request::ReadJourney(journey))?,
            |answer| match answer {
                Answer::Journey(record) => Ok(record.map(|record| *record)),
                other => Err(other),
            },
        )
    }

    fn claim(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<Option<Claim>, PersistError> {
        let claim = Claim::asked(journey, holder, token);
        expected(self.ask(&Request::claim(claim, lease))?, claimed)
    }

    /// Answered once readable there, and its durability read from a second
    /// frame on the same connection (`super::ahead`).
    fn claim_ahead(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<(Option<Claim>, Durable), PersistError> {
        self.claimed_ahead(Claim::asked(journey, holder, token), lease)
    }

    fn renew(&self, claims: &[Claim], lease: Duration) -> Result<Vec<Claim>, PersistError> {
        expected(self.ask(&Request::renew(claims.to_vec(), lease))?, held)
    }

    fn release(&self, claim: &Claim) -> Result<bool, PersistError> {
        expected(self.ask(&Request::Release(claim.clone()))?, yes)
    }

    /// Answered by the Storage node once durable there; what its batch
    /// worked is not told over the wire.
    fn hand_on(&self, hand_on: HandOn) -> Result<(bool, Durable), PersistError> {
        let taken = expected(self.ask(&Request::HandOn(hand_on))?, yes)?;
        Ok((taken, Durable::kept()))
    }

    fn turn(&self, turn: &Turn) -> Result<bool, PersistError> {
        self.commit_turn(Box::new(turn.clone()), None)
    }

    fn commit_turn(
        &self,
        turn: Box<Turn>,
        inline: Option<Vec<StreamChunk>>,
    ) -> Result<bool, PersistError> {
        let request = match inline {
            Some(records) => Request::TurnInline(turn, records),
            None => Request::Turn(turn),
        };
        expected(self.ask(&request)?, yes)
    }

    fn read_instance(&self, instance: u128) -> Result<Option<InstanceRecord>, PersistError> {
        expected(self.ask(&Request::ReadInstance(instance))?, kept_instance)
    }

    fn index_process_life(
        &self,
        records: &[super::super::LifeIndex],
        finish: Option<u128>,
    ) -> Result<bool, PersistError> {
        expected(
            self.ask(&Request::IndexProcessLife(records.to_vec(), finish))?,
            yes,
        )
    }

    fn read_process_population(
        &self,
        definition: u128,
        day: Option<u64>,
    ) -> Result<Option<super::super::ProcessPopulation>, PersistError> {
        expected(
            self.ask(&Request::ReadProcessPopulation(definition, day))?,
            super::expected::population,
        )
    }

    fn read_hop(&self, hop: u128) -> Result<Option<HopRecord>, PersistError> {
        expected(self.ask(&Request::ReadHop(hop))?, kept_hop)
    }

    fn read_instance_for(
        &self,
        correlations: &[u128],
        fallback: u128,
    ) -> Result<(u128, Option<InstanceRecord>), PersistError> {
        self.instance_for(correlations, fallback)
    }

    fn read_instance_key(&self, correlation: u128) -> Result<Option<u128>, PersistError> {
        self.instance_key(correlation)
    }

    /// Answered by the Storage node once written there, not once durable.
    fn write_crossings(&self, crossings: &[CrossingRecord]) -> Result<(), PersistError> {
        let asked = Request::WriteCrossings(crossings.to_vec());
        expected(self.ask(&asked)?, done)
    }

    fn read_crossings(&self) -> Result<Vec<CrossingRecord>, PersistError> {
        expected(self.ask(&Request::ReadCrossings)?, crossings)
    }

    fn turn_summary(
        &self,
        location: &str,
        delivered: Option<u128>,
    ) -> Result<Option<Vec<u8>>, PersistError> {
        expected(
            self.ask(&Request::TurnSummary(location.to_owned(), delivered))?,
            super::expected::bytes,
        )
    }

    fn write_audit(&self, entry: &AuditEntry) -> Result<(), PersistError> {
        expected(self.ask(&Request::WriteAudit(entry.clone()))?, done)
    }

    fn keep_audit(&self, most: u32, chunk: usize) -> Result<u32, PersistError> {
        expected(
            self.ask(&Request::KeepAudit(most, chunk as u64))?,
            |answer| match answer {
                Answer::Count(count) => Ok(count),
                other => Err(other),
            },
        )
    }

    fn read_kept_audit(&self, id: AuditId) -> Result<Option<KeptAudit>, PersistError> {
        expected(
            self.ask(&Request::ReadKeptAudit(id))?,
            |answer| match answer {
                Answer::Audit(entry) => Ok(entry.map(|entry| *entry)),
                other => Err(other),
            },
        )
    }

    fn read_kept_audit_stream(
        &self,
        id: AuditId,
        stream: StreamId,
    ) -> Result<Option<StreamRecord>, PersistError> {
        expected(
            self.ask(&Request::ReadKeptAuditStream(id, stream))?,
            super::expected::stream,
        )
    }

    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<StreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>, PersistError> {
        expected(
            self.ask(&Request::ReadKeptAuditChunk(id, stream, index))?,
            super::expected::bytes,
        )
    }

    fn write_administration(&self, record: &AdministrationRecord) -> Result<(), PersistError> {
        expected(
            self.ask(&Request::WriteAdministration(record.clone()))?,
            done,
        )
    }

    fn read_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<Option<AdministrationRecord>, PersistError> {
        expected(
            self.ask(&Request::ReadAdministration(kind, id))?,
            super::expected::administration,
        )
    }

    fn remove_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<(), PersistError> {
        expected(self.ask(&Request::RemoveAdministration(kind, id))?, done)
    }

    fn write_secret(&self, secret: &SecretRecord) -> Result<(), PersistError> {
        let asked = Request::WriteSecret(Box::new(secret.clone()));
        expected(self.ask(&asked)?, done)
    }

    fn read_secret(&self, name: &SecretName) -> Result<Option<SecretRecord>, PersistError> {
        expected(
            self.ask(&Request::ReadSecret(name.clone()))?,
            |answer| match answer {
                Answer::Secret(record) => Ok(record.map(|record| *record)),
                other => Err(other),
            },
        )
    }

    fn list_secrets(&self) -> Result<Vec<SecretEntry>, PersistError> {
        expected(self.ask(&Request::ListSecrets)?, secrets)
    }

    fn write_member(&self, member: &MemberRecord) -> Result<(), PersistError> {
        let asked = Request::WriteMember(Box::new(member.clone()));
        expected(self.ask(&asked)?, done)
    }

    fn read_members(&self) -> Result<Vec<MemberRecord>, PersistError> {
        expected(self.ask(&Request::ReadMembers)?, members)
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord, PersistError> {
        expected(self.ask(&Request::AskAct(Box::new(act.clone())))?, kept_act)
    }

    fn decide_act(&self, act: u128, said: (ActOutcome, &str)) -> Result<ActRecord, PersistError> {
        let asked = Request::DecideAct(act, said.0, said.1.to_string());
        expected(self.ask(&asked)?, kept_act)
    }

    fn read_acts(
        &self,
        node: &str,
        (after, most): (u64, u32),
        open: bool,
    ) -> Result<Vec<ActRecord>, PersistError> {
        let asked = Request::ReadActs(node.to_string(), after, most, open);
        expected(self.ask(&asked)?, acts)
    }

    fn query(&self, query: &Query) -> Result<Vec<u128>, PersistError> {
        expected(self.ask(&Request::Query(query.clone()))?, records)
    }
}
