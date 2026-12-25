//! Each of Xmip Storage's operations as a node asks it of a Storage node:
//! its request, and the answer it expects ([`super::StorageClient`]).

use std::sync::Arc;
use std::time::Duration;

use xcore::{AuditId, JourneyId, MessageId, SecretName, StreamId};

use super::super::wire::Request;
use super::StorageClient;
use super::expected::{
    acts, administration, audit, bytes, claimed, count, crossings, dead_entry, dead_queue, done,
    due_queue, failed_queue, held, kept_act, kept_hop, kept_instance, members, population, records,
    replayed, secret, secrets, yes,
};
use crate::PersistError;
use crate::storage::{
    ActOutcome, ActRecord, AdministrationKind, AdministrationRecord, AuditEntry, Claim, Claimed,
    CrossingRecord, DeadEntry, DeadQueue, DuePart, DueQueue, Durable, FailedQueue, HandOn, Head,
    HeldQueue, HopRecord, InstanceRecord, JourneyRecord, KeptAudit, LifeIndex, MemberRecord,
    MessageRecord, Moved, Position, ProcessPopulation, Publication, Query, Replay, Replayed,
    SecretEntry, SecretRecord, StreamChunk, StreamRecord, Taken, Turn, Waiter, XmipStorage,
};

type Result<T> = std::result::Result<T, PersistError>;

impl XmipStorage for StorageClient {
    fn claim_read(
        &self,
        queue: u128,
        at: u64,
        claim: (JourneyId, &str, u128),
        lease: Duration,
        instance: Option<u128>,
    ) -> Result<Option<Box<Taken>>> {
        self.take_read(queue, at, claim, lease, instance)
    }

    fn pinned(&self) -> Option<Arc<dyn XmipStorage>> {
        self.pinned_client()
            .map(|pinned| Arc::new(pinned) as Arc<dyn XmipStorage>)
    }

    fn receive_input(&self, input: crate::storage::ReceiveInput) -> Result<bool> {
        self.request(&Request::ReceiveInput(input), yes)
    }

    fn prepare_chunk(&self, piece: StreamChunk, end: Option<StreamRecord>) -> Result<()> {
        self.request(&Request::PrepareChunk(piece, end), done)
    }

    fn write_chunk(&self, chunk: &StreamChunk) -> Result<()> {
        self.request(&Request::WriteChunk(chunk.clone()), done)
    }

    fn read_chunk(&self, stream: StreamId, index: u32) -> Result<Option<StreamChunk>> {
        self.chunk(stream, index)
    }

    fn write_stream(&self, last: &StreamChunk, stream: &StreamRecord) -> Result<()> {
        self.request(&Request::WriteStream(last.clone(), *stream), done)
    }

    fn read_stream(&self, stream: StreamId) -> Result<Option<StreamRecord>> {
        self.stream(stream)
    }

    fn write_message(&self, message: &MessageRecord) -> Result<()> {
        self.request(&Request::WriteMessage(message.clone()), done)
    }

    fn read_message(&self, message: MessageId) -> Result<Option<MessageRecord>> {
        self.message(message)
    }

    fn write_journey(&self, journey: &JourneyRecord) -> Result<()> {
        self.request(&Request::WriteJourney(journey.clone()), done)
    }

    /// Answered by the Storage node once durable there.
    fn publish(&self, publication: Publication) -> Result<(Vec<Claim>, Durable)> {
        self.published(&Request::Publish(Box::new(publication)))
    }

    fn publish_source(
        &self,
        source: Option<[u8; 32]>,
        digest: [u8; 32],
        input: Option<crate::storage::ReceiveStreams>,
        publication: crate::storage::SourceWrite,
    ) -> Result<(Option<Vec<Claim>>, Durable)> {
        use super::super::wire::Answer;
        let request = Request::PublishSource(source, digest, input, Box::new(publication));
        let answer = self.request(&request, |a| match a {
            Answer::Done => Ok(None),
            Answer::Claims(claims) => Ok(Some(claims)),
            other => Err(other),
        })?;
        Ok((answer, Durable::kept()))
    }

    fn publish_batch(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
    ) -> Result<(Vec<Claim>, Durable)> {
        self.published(&Request::PublishBatch(parent, children))
    }

    fn stage_record(&self, parent: MessageId, chunk: StreamChunk) -> Result<()> {
        self.request(&Request::StageRecord(parent, chunk), done)
    }

    fn publish_inline(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
        records: Vec<StreamChunk>,
    ) -> Result<(Vec<Claim>, Durable)> {
        self.published(&Request::PublishInline(parent, children, records))
    }

    fn turn_inline(&self, turn: &Turn, records: Vec<StreamChunk>) -> Result<bool> {
        self.commit_turn(Box::new(turn.clone()), Some(records))
    }

    fn prepare_child(
        &self,
        parent: MessageId,
        index: u64,
        child: Publication,
        chunk: StreamChunk,
    ) -> Result<()> {
        self.request(
            &Request::Prepare(parent, index, Box::new(child), chunk),
            done,
        )
    }
    fn seal_children(&self, parent: MessageId, count: u64) -> Result<()> {
        self.request(&Request::Seal(parent, count), done)
    }
    fn release_children(&self) -> Result<bool> {
        self.request(&Request::ReleasePage, yes)
    }

    /// Advance one FIFO page and report whether this parent still waits.
    fn release_through(&self, parent: MessageId) -> Result<bool> {
        self.request(&Request::ReleaseThrough(parent), yes)
    }

    fn has_publication(&self, parent: MessageId) -> Result<bool> {
        self.request(&Request::HasPublication(parent), yes)
    }

    fn renew_records(&self, parent: MessageId) -> Result<()> {
        self.request(&Request::RenewRecords(parent), done)
    }

    fn discard_record(&self, parent: MessageId, stream: StreamId) -> Result<()> {
        self.request(&Request::DiscardRecord(parent, stream), done)
    }

    fn publish_records(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
        streams: Vec<u128>,
    ) -> Result<(Vec<Claim>, Durable)> {
        let request = Request::PublishRecords(parent, children, streams);
        self.published(&request)
    }

    fn read_held(&self, queue: u128, from: u64, most: u32) -> Result<HeldQueue> {
        self.places(queue, (from, most))
    }

    fn read_head(&self, queue: u128, most: u32) -> Result<Head> {
        self.head(queue, most)
    }

    fn read_heads(&self, queues: &[u128], most: u32) -> Result<Vec<Head>> {
        self.heads(queues, most)
    }

    fn read_claimed(&self, q: u128, at: u64, j: JourneyId) -> Result<Claimed> {
        self.claimed(q, at, j)
    }

    fn read_failed(&self, queue: u128, from: u64, most: u32) -> Result<FailedQueue> {
        self.request(&Request::ReadFailed(queue, from, most), failed_queue)
    }

    fn read_due(&self, q: u128, p: DuePart, f: (u64, u64), m: u32) -> Result<DueQueue> {
        self.request(&Request::ReadDue(q, p, f, m), due_queue)
    }

    fn wait_queues(
        &self,
        seen: &[Position],
        asked: (Duration, u32),
        waiter: &Arc<Waiter>,
    ) -> Result<Vec<Moved>> {
        self.waited(seen, asked, waiter)
    }

    fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue> {
        self.request(&Request::ReadDead(queue, from, most), dead_queue)
    }

    fn read_dead_message(&self, queue: u128, message: MessageId) -> Result<DeadEntry> {
        self.request(&Request::ReadDeadMessage(queue, message), dead_entry)
    }

    fn replay(&self, replay: &Replay) -> Result<Replayed> {
        self.request(&Request::Replay(Box::new(replay.clone())), replayed)
    }

    fn read_journey(&self, journey: JourneyId) -> Result<Option<JourneyRecord>> {
        self.request(&Request::ReadJourney(journey), super::expected::journey)
    }

    fn reserve(&self, claim: Claim, lease: Duration) -> Result<crate::storage::Reservation> {
        let nanos = crate::storage::row::span_nanos(lease);
        self.request(&Request::Reserve(claim, nanos), super::expected::reserved)
    }

    fn claim(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<Option<Claim>> {
        let claim = Claim::asked(journey, holder, token);
        self.request(&Request::claim(claim, lease), claimed)
    }

    /// Answered once readable there, and its durability read from a second
    /// frame on the same connection (`super::ahead`).
    fn claim_ahead(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<(Option<Claim>, Durable)> {
        self.claimed_ahead(Claim::asked(journey, holder, token), lease)
    }

    fn renew(&self, claims: &[Claim], lease: Duration) -> Result<Vec<Claim>> {
        self.request(&Request::renew(claims.to_vec(), lease), held)
    }

    fn release(&self, claim: &Claim) -> Result<bool> {
        self.request(&Request::Release(claim.clone()), yes)
    }

    /// Answered by the Storage node once durable there; what its batch
    /// worked is not told over the wire.
    fn hand_on(&self, hand_on: HandOn) -> Result<(bool, Durable)> {
        let taken = self.request(&Request::HandOn(hand_on), yes)?;
        Ok((taken, Durable::kept()))
    }

    fn turn(&self, turn: &Turn) -> Result<bool> {
        self.commit_turn(Box::new(turn.clone()), None)
    }

    fn commit_turn(&self, turn: Box<Turn>, inline: Option<Vec<StreamChunk>>) -> Result<bool> {
        let request = match inline {
            Some(records) => Request::TurnInline(turn, records),
            None => Request::Turn(turn),
        };
        self.request(&request, yes)
    }

    fn read_instance(&self, instance: u128) -> Result<Option<InstanceRecord>> {
        self.request(&Request::ReadInstance(instance), kept_instance)
    }

    fn index_process_life(&self, records: &[LifeIndex], finish: Option<u128>) -> Result<bool> {
        self.request(&Request::IndexProcessLife(records.to_vec(), finish), yes)
    }

    fn read_process_population(
        &self,
        definition: u128,
        day: Option<u64>,
    ) -> Result<Option<ProcessPopulation>> {
        self.request(&Request::ReadProcessPopulation(definition, day), population)
    }

    fn read_checkpoint(&self, key: [u8; 32]) -> Result<Option<Vec<u8>>> {
        self.request(&Request::ReadCheckpoint(key), bytes)
    }

    fn read_hop(&self, hop: u128) -> Result<Option<HopRecord>> {
        self.request(&Request::ReadHop(hop), kept_hop)
    }

    fn read_turn(&self, keys: &[u128], journey: u128) -> Result<crate::storage::TurnRead> {
        super::expected::expected(
            self.ask(&Request::ReadTurn(keys.to_vec(), journey))?,
            |answer| match answer {
                super::Answer::TurnRead(turn) => Ok(*turn),
                other => Err(other),
            },
        )
    }

    fn read_instance_for(
        &self,
        correlations: &[u128],
        fallback: u128,
    ) -> Result<(u128, Option<InstanceRecord>)> {
        self.instance_for(correlations, fallback)
    }

    fn read_instance_key(&self, correlation: u128) -> Result<Option<u128>> {
        self.instance_key(correlation)
    }

    /// Answered by the Storage node once written there, not once durable.
    fn write_crossings(&self, crossings: &[CrossingRecord]) -> Result<()> {
        let asked = Request::WriteCrossings(crossings.to_vec());
        self.request(&asked, done)
    }

    fn read_crossings(&self) -> Result<Vec<CrossingRecord>> {
        self.request(&Request::ReadCrossings, crossings)
    }

    fn turn_summary(&self, location: &str, delivered: Option<u128>) -> Result<Option<Vec<u8>>> {
        self.request(&Request::TurnSummary(location.to_owned(), delivered), bytes)
    }

    fn write_audit(&self, entry: &AuditEntry) -> Result<()> {
        self.request(&Request::WriteAudit(entry.clone()), done)
    }

    fn keep_audit(&self, most: u32, chunk: usize) -> Result<u32> {
        self.request(&Request::KeepAudit(most, chunk as u64), count)
    }

    fn read_kept_audit(&self, id: AuditId) -> Result<Option<KeptAudit>> {
        self.request(&Request::ReadKeptAudit(id), audit)
    }

    fn read_kept_audit_stream(
        &self,
        id: AuditId,
        stream: StreamId,
    ) -> Result<Option<StreamRecord>> {
        self.request(
            &Request::ReadKeptAuditStream(id, stream),
            super::expected::stream,
        )
    }

    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<StreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>> {
        self.request(&Request::ReadKeptAuditChunk(id, stream, index), bytes)
    }

    fn write_administration(&self, record: &AdministrationRecord) -> Result<()> {
        self.request(&Request::WriteAdministration(record.clone()), done)
    }

    fn read_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<Option<AdministrationRecord>> {
        self.request(&Request::ReadAdministration(kind, id), administration)
    }

    fn remove_administration(&self, kind: AdministrationKind, id: u128) -> Result<()> {
        self.request(&Request::RemoveAdministration(kind, id), done)
    }

    fn write_secret(&self, secret: &SecretRecord) -> Result<()> {
        let asked = Request::WriteSecret(Box::new(secret.clone()));
        self.request(&asked, done)
    }

    fn read_secret(&self, name: &SecretName) -> Result<Option<SecretRecord>> {
        self.request(&Request::ReadSecret(name.clone()), secret)
    }

    fn list_secrets(&self) -> Result<Vec<SecretEntry>> {
        self.request(&Request::ListSecrets, secrets)
    }

    fn write_member(&self, member: &MemberRecord) -> Result<()> {
        let asked = Request::WriteMember(Box::new(member.clone()));
        self.request(&asked, done)
    }

    fn read_members(&self) -> Result<Vec<MemberRecord>> {
        self.request(&Request::ReadMembers, members)
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord> {
        self.request(&Request::AskAct(Box::new(act.clone())), kept_act)
    }

    fn decide_act(&self, act: u128, said: (ActOutcome, &str)) -> Result<ActRecord> {
        let asked = Request::DecideAct(act, said.0, said.1.to_string());
        self.request(&asked, kept_act)
    }

    fn read_acts(
        &self,
        node: &str,
        (after, most): (u64, u32),
        open: bool,
    ) -> Result<Vec<ActRecord>> {
        let asked = Request::ReadActs(node.to_string(), after, most, open);
        self.request(&asked, acts)
    }

    fn query(&self, query: &Query) -> Result<Vec<u128>> {
        self.request(&Request::Query(query.clone()), records)
    }
}
