//! Each of Xmip Storage's operations as a node asks it of a Storage node:
//! its request, and the answer it expects ([`super::StorageClient`]).

use std::sync::Arc;
use std::time::Duration;

use xcore::{AuditId, XmipJourneyId, XmipMessageId, XmipStreamId};

use super::super::wire::{Answer, Request};
use super::StorageClient;
use super::expected::{
    audit, bytes, claimed, count, crossings, dead_entry, dead_queue, done, due_queue, failed_queue,
    held, journey, journey_entry, journey_standing, kept_hop, kept_instance, population, records,
    replayed, reserved, turn_read, yes,
};
use crate::PersistError;
use crate::storage::{
    AuditEntry, BatchInput, Claim, Claimed, CrossingRecord, DeadEntry, DeadQueue, DuePart,
    DueQueue, Durable, FailedQueue, HandOn, Head, HeldQueue, HopRecord, InstanceRecord, KeptAudit,
    LifeIndex, Moved, Position, ProcessPopulation, Publication, Query, Replay, Replayed, Taken,
    Turn, Waiter, XmipJourneyEntryRecord, XmipJourneyRecord, XmipKeptJourney, XmipMessageRecord,
    XmipStorage, XmipStreamChunk, XmipStreamRecord,
};

type Result<T> = std::result::Result<T, PersistError>;

/// This node's claims on what was published, and when it is durable.
type Published = Result<(Vec<Claim>, Durable)>;

impl XmipStorage for StorageClient {
    fn claim_read(
        &self,
        queue: u128,
        at: u64,
        claim: (XmipJourneyId, &str, u128),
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

    fn prepare_chunk(&self, piece: XmipStreamChunk, end: Option<XmipStreamRecord>) -> Result<()> {
        self.request(&Request::PrepareChunk(piece, end), done)
    }

    fn write_chunk(&self, chunk: &XmipStreamChunk) -> Result<()> {
        self.request(&Request::WriteChunk(chunk.clone()), done)
    }

    fn read_chunk(&self, stream: XmipStreamId, index: u32) -> Result<Option<XmipStreamChunk>> {
        self.chunk(stream, index)
    }

    fn write_stream(&self, last: &XmipStreamChunk, stream: &XmipStreamRecord) -> Result<()> {
        self.request(&Request::WriteStream(last.clone(), *stream), done)
    }

    fn read_stream(&self, stream: XmipStreamId) -> Result<Option<XmipStreamRecord>> {
        self.stream(stream)
    }

    fn write_message(&self, message: &XmipMessageRecord) -> Result<()> {
        self.request(&Request::WriteMessage(message.clone()), done)
    }

    fn read_message(&self, message: XmipMessageId) -> Result<Option<XmipMessageRecord>> {
        self.message(message)
    }

    fn write_journey(&self, journey: &XmipJourneyRecord) -> Result<()> {
        self.request(&Request::WriteJourney(journey.clone()), done)
    }

    /// Answered by the Storage node once durable there.
    fn publish(&self, publication: Publication) -> Published {
        self.published(&Request::Publish(Box::new(publication)))
    }

    fn publish_source(
        &self,
        source: Option<crate::storage::Receipt>,
        digest: [u8; 32],
        input: Option<crate::storage::XmipReceiveStreams>,
        publication: crate::storage::SourceWrite,
    ) -> Result<(Option<Vec<Claim>>, Durable)> {
        let request = Request::PublishSource(source, digest, input, Box::new(publication));
        let answer = self.request(&request, |a| match a {
            Answer::Done => Ok(None),
            Answer::Claims(claims) => Ok(Some(claims)),
            other => Err(other),
        })?;
        Ok((answer, Durable::kept()))
    }

    fn publish_inputs(&self, inputs: Vec<BatchInput>) -> Published {
        self.published(&Request::PublishInputs(inputs))
    }

    fn publish_batch(&self, parent: XmipMessageId, children: Vec<Publication>) -> Published {
        self.published(&Request::PublishBatch(parent, children))
    }

    fn stage_record(&self, parent: XmipMessageId, chunk: XmipStreamChunk) -> Result<()> {
        self.request(&Request::StageRecord(parent, chunk), done)
    }

    fn publish_inline(
        &self,
        parent: XmipMessageId,
        children: Vec<Publication>,
        records: Vec<XmipStreamChunk>,
    ) -> Published {
        self.published(&Request::PublishInline(parent, children, records))
    }

    fn turn_inline(&self, turn: &Turn, records: Vec<XmipStreamChunk>) -> Result<bool> {
        self.commit_turn(Box::new(turn.clone()), Some(records))
    }

    fn prepare_child(
        &self,
        parent: XmipMessageId,
        index: u64,
        child: Publication,
        chunk: XmipStreamChunk,
    ) -> Result<()> {
        let request = Request::Prepare(parent, index, Box::new(child), chunk);
        self.request(&request, done)
    }
    fn seal_children(&self, parent: XmipMessageId, count: u64) -> Result<()> {
        self.request(&Request::Seal(parent, count), done)
    }
    fn release_children(&self) -> Result<bool> {
        self.request(&Request::ReleasePage, yes)
    }

    /// Advance one FIFO page and report whether this parent still waits.
    fn release_through(&self, parent: XmipMessageId) -> Result<bool> {
        self.request(&Request::ReleaseThrough(parent), yes)
    }

    fn has_publication(&self, parent: XmipMessageId) -> Result<bool> {
        self.request(&Request::HasPublication(parent), yes)
    }

    fn renew_records(&self, parent: XmipMessageId) -> Result<()> {
        self.request(&Request::RenewRecords(parent), done)
    }

    fn discard_record(&self, parent: XmipMessageId, stream: XmipStreamId) -> Result<()> {
        self.request(&Request::DiscardRecord(parent, stream), done)
    }

    fn publish_records(
        &self,
        parent: XmipMessageId,
        children: Vec<Publication>,
        streams: Vec<u128>,
    ) -> Published {
        self.published(&Request::PublishRecords(parent, children, streams))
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

    fn read_claimed(&self, q: u128, at: u64, j: XmipJourneyId) -> Result<Claimed> {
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

    fn serving(&self, within: Duration, waiter: &Arc<Waiter>) -> Result<()> {
        self.served(within, waiter)
    }

    fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue> {
        self.request(&Request::ReadDead(queue, from, most), dead_queue)
    }

    fn read_dead_message(&self, queue: u128, message: XmipMessageId) -> Result<DeadEntry> {
        self.request(&Request::ReadDeadMessage(queue, message), dead_entry)
    }

    fn replay(&self, replay: &Replay) -> Result<Replayed> {
        self.request(&Request::Replay(Box::new(replay.clone())), replayed)
    }

    fn read_journey(&self, id: XmipJourneyId) -> Result<Option<XmipJourneyRecord>> {
        self.request(&Request::ReadJourney(id), journey)
    }

    fn read_journey_standing(&self, id: XmipJourneyId) -> Result<Option<XmipKeptJourney>> {
        self.request(&Request::ReadJourneyStanding(id), journey_standing)
    }

    fn read_journey_entry(
        &self,
        id: XmipJourneyId,
        number: u32,
    ) -> Result<Option<XmipJourneyEntryRecord>> {
        self.request(&Request::ReadJourneyEntry(id, number), journey_entry)
    }

    fn reserve(&self, claim: Claim, lease: Duration) -> Result<crate::storage::Reservation> {
        let nanos = xcore::clock::nanos_u64(lease);
        self.request(&Request::Reserve(claim, nanos), reserved)
    }

    fn claim(
        &self,
        journey: XmipJourneyId,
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
        journey: XmipJourneyId,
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

    fn hand_on_read(
        &self,
        hand_on: HandOn,
        queues: &[u128],
        most: u32,
    ) -> Result<(bool, Durable, Vec<Head>)> {
        self.handed_with_heads(hand_on, queues, most)
    }

    fn turn(&self, turn: &Turn) -> Result<bool> {
        self.commit_turn(Box::new(turn.clone()), None)
    }

    fn commit_turn(&self, turn: Box<Turn>, inline: Option<Vec<XmipStreamChunk>>) -> Result<bool> {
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
        self.request(&Request::ReadTurn(keys.to_vec(), journey), turn_read)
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
        stream: XmipStreamId,
    ) -> Result<Option<XmipStreamRecord>> {
        self.request(
            &Request::ReadKeptAuditStream(id, stream),
            super::expected::stream,
        )
    }

    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<XmipStreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>> {
        self.request(&Request::ReadKeptAuditChunk(id, stream, index), bytes)
    }

    fn archived_audit(&self, writer: &str) -> Result<Option<xcore::audit_chain::Head>> {
        let held = self.request(&Request::ArchivedAudit(writer.to_string()), bytes)?;
        held.map(|held| {
            xcore::audit_chain::Head::from_bytes(&held).ok_or_else(|| PersistError::Failed {
                reason: "a Storage node answered no head of an audit chain".to_string(),
            })
        })
        .transpose()
    }

    fn query(&self, query: &Query) -> Result<Vec<u128>> {
        self.request(&Request::Query(query.clone()), records)
    }
}
