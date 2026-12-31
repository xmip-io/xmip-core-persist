//! Delegate each operation to the current primary. Local callers may reach
//! it remotely. A standby refuses incoming requests from other nodes.

use std::sync::Arc;
use std::time::Duration;

use xcore::{AuditId, XmipJourneyId, XmipMessageId, XmipStreamId};

use crate::PersistError;
use crate::storage::{
    AuditEntry, BatchInput, Claim, Claimed, CrossingRecord, DeadEntry, DeadQueue, DuePart,
    DueQueue, Durable, FailedQueue, HandOn, Head, HeldQueue, InstanceRecord, KeptAudit, Moved,
    Position, Publication, Query, Replay, Replayed, Turn, Waiter, XmipJourneyEntryRecord,
    XmipJourneyRecord, XmipKeptJourney, XmipMessageRecord, XmipStorage, XmipStreamChunk,
    XmipStreamRecord,
};

use super::Delegated;

type Result<T> = std::result::Result<T, PersistError>;

/// This node's claims on what was published, and when it is durable.
type Published = Result<(Vec<Claim>, Durable)>;

impl XmipStorage for Delegated {
    fn claim_read(
        &self,
        queue: u128,
        at: u64,
        claim: (XmipJourneyId, &str, u128),
        lease: Duration,
        instance: Option<u128>,
    ) -> Result<Option<Box<crate::storage::Taken>>> {
        self.now()?
            .storage
            .claim_read(queue, at, claim, lease, instance)
    }

    fn receive_input(&self, input: crate::storage::ReceiveInput) -> Result<bool> {
        self.now()?.storage.receive_input(input)
    }

    fn prepare_chunk(&self, piece: XmipStreamChunk, end: Option<XmipStreamRecord>) -> Result<()> {
        self.now()?.storage.prepare_chunk(piece, end)
    }

    fn write_chunk(&self, chunk: &XmipStreamChunk) -> Result<()> {
        self.now()?.storage.write_chunk(chunk)
    }

    fn read_chunk(&self, s: XmipStreamId, index: u32) -> Result<Option<XmipStreamChunk>> {
        self.now()?.storage.read_chunk(s, index)
    }

    fn write_stream(&self, last: &XmipStreamChunk, s: &XmipStreamRecord) -> Result<()> {
        self.now()?.storage.write_stream(last, s)
    }

    fn read_stream(&self, s: XmipStreamId) -> Result<Option<XmipStreamRecord>> {
        self.now()?.storage.read_stream(s)
    }

    fn write_message(&self, message: &XmipMessageRecord) -> Result<()> {
        self.now()?.storage.write_message(message)
    }

    fn read_message(&self, message: XmipMessageId) -> Result<Option<XmipMessageRecord>> {
        self.now()?.storage.read_message(message)
    }

    fn write_journey(&self, journey: &XmipJourneyRecord) -> Result<()> {
        self.now()?.storage.write_journey(journey)
    }

    fn read_journey(&self, journey: XmipJourneyId) -> Result<Option<XmipJourneyRecord>> {
        self.now()?.storage.read_journey(journey)
    }

    fn read_journey_standing(&self, journey: XmipJourneyId) -> Result<Option<XmipKeptJourney>> {
        self.now()?.storage.read_journey_standing(journey)
    }

    fn read_journey_entry(
        &self,
        journey: XmipJourneyId,
        number: u32,
    ) -> Result<Option<XmipJourneyEntryRecord>> {
        self.now()?.storage.read_journey_entry(journey, number)
    }

    fn publish(&self, publication: Publication) -> Published {
        self.now()?.storage.publish(publication)
    }

    fn publish_source(
        &self,
        source: Option<crate::storage::Receipt>,
        digest: [u8; 32],
        input: Option<crate::storage::XmipReceiveStreams>,
        publication: crate::storage::SourceWrite,
    ) -> Result<(Option<Vec<Claim>>, Durable)> {
        self.now()?
            .storage
            .publish_source(source, digest, input, publication)
    }

    fn publish_inputs(&self, inputs: Vec<BatchInput>) -> Published {
        self.now()?.storage.publish_inputs(inputs)
    }

    fn publish_batch(&self, parent: XmipMessageId, children: Vec<Publication>) -> Published {
        self.now()?.storage.publish_batch(parent, children)
    }

    fn stage_record(&self, parent: XmipMessageId, chunk: XmipStreamChunk) -> Result<()> {
        self.now()?.storage.stage_record(parent, chunk)
    }

    fn publish_inline(
        &self,
        parent: XmipMessageId,
        children: Vec<Publication>,
        inline: Vec<XmipStreamChunk>,
    ) -> Published {
        self.now()?.storage.publish_inline(parent, children, inline)
    }

    fn turn_inline(&self, turn: &Turn, records: Vec<XmipStreamChunk>) -> Result<bool> {
        self.now()?.storage.turn_inline(turn, records)
    }

    fn prepare_child(
        &self,
        parent: XmipMessageId,
        at: u64,
        child: Publication,
        chunk: XmipStreamChunk,
    ) -> Result<()> {
        self.now()?.storage.prepare_child(parent, at, child, chunk)
    }
    fn seal_children(&self, parent: XmipMessageId, count: u64) -> Result<()> {
        self.now()?.storage.seal_children(parent, count)
    }
    fn release_children(&self) -> Result<bool> {
        self.now()?.storage.release_children()
    }

    /// Advance one FIFO page and report whether this parent still waits.
    fn release_through(&self, parent: XmipMessageId) -> Result<bool> {
        self.now()?.storage.release_through(parent)
    }

    fn has_publication(&self, parent: XmipMessageId) -> Result<bool> {
        self.now()?.storage.has_publication(parent)
    }

    fn renew_records(&self, parent: XmipMessageId) -> Result<()> {
        self.now()?.storage.renew_records(parent)
    }

    fn discard_record(&self, parent: XmipMessageId, stream: XmipStreamId) -> Result<()> {
        self.now()?.storage.discard_record(parent, stream)
    }

    fn publish_records(
        &self,
        parent: XmipMessageId,
        children: Vec<Publication>,
        streams: Vec<u128>,
    ) -> Published {
        self.now()?
            .storage
            .publish_records(parent, children, streams)
    }

    fn read_held(&self, queue: u128, from: u64, most: u32) -> Result<HeldQueue> {
        self.now()?.storage.read_held(queue, from, most)
    }

    fn read_head(&self, queue: u128, most: u32) -> Result<Head> {
        self.now()?.storage.read_head(queue, most)
    }

    fn read_heads(&self, queues: &[u128], most: u32) -> Result<Vec<Head>> {
        self.now()?.storage.read_heads(queues, most)
    }

    fn read_failed(&self, queue: u128, from: u64, most: u32) -> Result<FailedQueue> {
        self.now()?.storage.read_failed(queue, from, most)
    }

    fn read_due(&self, q: u128, p: DuePart, f: (u64, u64), m: u32) -> Result<DueQueue> {
        self.now()?.storage.read_due(q, p, f, m)
    }

    fn read_claimed(&self, queue: u128, at: u64, journey: XmipJourneyId) -> Result<Claimed> {
        self.now()?.storage.read_claimed(queue, at, journey)
    }

    fn serving(&self, within: Duration, waiter: &Arc<Waiter>) -> Result<()> {
        // The loan given back before the wait, as below.
        let asked = self.now()?.storage;
        asked.serving(within, waiter)
    }

    /// Not lent for the wait: a primary stopping waits for no one waiting
    /// on its queues. One that steps down or stops refuses each wait on
    /// them (`super::super::watch`), and the wait is asked again at once of
    /// what answers now — the new primary, over the wire — where that is
    /// another.
    fn wait_queues(
        &self,
        seen: &[Position],
        wait: (Duration, u32),
        waiter: &Arc<Waiter>,
    ) -> Result<Vec<Moved>> {
        let asked = self.now()?.storage;
        match asked.wait_queues(seen, wait, waiter) {
            Err(PersistError::Standby { reason }) if !waiter.is_stopped() => {
                let now = self.now()?.storage;
                if Arc::ptr_eq(&now, &asked) {
                    return Err(PersistError::Standby { reason });
                }
                now.wait_queues(seen, wait, waiter)
            }
            answered => answered,
        }
    }

    fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue> {
        self.now()?.storage.read_dead(queue, from, most)
    }

    fn read_dead_message(&self, queue: u128, m: XmipMessageId) -> Result<DeadEntry> {
        self.now()?.storage.read_dead_message(queue, m)
    }

    fn replay(&self, replay: &Replay) -> Result<Replayed> {
        self.now()?.storage.replay(replay)
    }

    fn reserve(&self, claim: Claim, lease: Duration) -> Result<crate::storage::Reservation> {
        self.now()?.storage.reserve(claim, lease)
    }

    fn claim(
        &self,
        journey: XmipJourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<Option<Claim>> {
        self.now()?.storage.claim(journey, holder, token, lease)
    }

    /// Durability outlives the loan. A stopping primary syncs before releasing it.
    fn claim_ahead(
        &self,
        journey: XmipJourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<(Option<Claim>, Durable)> {
        self.now()?
            .storage
            .claim_ahead(journey, holder, token, lease)
    }

    fn renew(&self, claims: &[Claim], lease: Duration) -> Result<Vec<Claim>> {
        self.now()?.storage.renew(claims, lease)
    }

    fn release(&self, claim: &Claim) -> Result<bool> {
        self.now()?.storage.release(claim)
    }

    fn hand_on(&self, hand_on: HandOn) -> Result<(bool, Durable)> {
        self.now()?.storage.hand_on(hand_on)
    }

    fn hand_on_read(
        &self,
        hand_on: HandOn,
        queues: &[u128],
        most: u32,
    ) -> Result<(bool, Durable, Vec<Head>)> {
        self.now()?.storage.hand_on_read(hand_on, queues, most)
    }

    fn turn(&self, turn: &Turn) -> Result<bool> {
        self.now()?.storage.turn(turn)
    }

    fn commit_turn(&self, turn: Box<Turn>, inline: Option<Vec<XmipStreamChunk>>) -> Result<bool> {
        self.now()?.storage.commit_turn(turn, inline)
    }

    fn read_instance(&self, instance: u128) -> Result<Option<InstanceRecord>> {
        self.now()?.storage.read_instance(instance)
    }

    fn index_process_life(
        &self,
        records: &[crate::storage::LifeIndex],
        finish: Option<u128>,
    ) -> Result<bool> {
        self.now()?.storage.index_process_life(records, finish)
    }

    fn read_process_population(
        &self,
        definition: u128,
        day: Option<u64>,
    ) -> Result<Option<crate::storage::ProcessPopulation>> {
        self.now()?.storage.read_process_population(definition, day)
    }

    fn read_turn(&self, keys: &[u128], journey: u128) -> Result<crate::storage::TurnRead> {
        self.now()?.storage.read_turn(keys, journey)
    }

    fn read_instance_for(
        &self,
        correlations: &[u128],
        fallback: u128,
    ) -> Result<(u128, Option<InstanceRecord>)> {
        self.now()?
            .storage
            .read_instance_for(correlations, fallback)
    }

    fn read_instance_key(&self, correlation: u128) -> Result<Option<u128>> {
        self.now()?.storage.read_instance_key(correlation)
    }

    fn read_checkpoint(&self, key: [u8; 32]) -> Result<Option<Vec<u8>>> {
        self.now()?.storage.read_checkpoint(key)
    }

    fn read_hop(&self, hop: u128) -> Result<Option<crate::storage::HopRecord>> {
        self.now()?.storage.read_hop(hop)
    }

    fn write_crossings(&self, crossings: &[CrossingRecord]) -> Result<()> {
        self.now()?.storage.write_crossings(crossings)
    }

    fn read_crossings(&self) -> Result<Vec<CrossingRecord>> {
        self.now()?.storage.read_crossings()
    }

    fn turn_summary(&self, location: &str, delivered: Option<u128>) -> Result<Option<Vec<u8>>> {
        self.now()?.storage.turn_summary(location, delivered)
    }

    fn write_audit(&self, entry: &AuditEntry) -> Result<()> {
        self.now()?.storage.write_audit(entry)
    }

    fn keep_audit(&self, most: u32, chunk: usize) -> Result<u32> {
        self.now()?.storage.keep_audit(most, chunk)
    }

    fn read_kept_audit(&self, id: AuditId) -> Result<Option<KeptAudit>> {
        self.now()?.storage.read_kept_audit(id)
    }

    fn read_kept_audit_stream(
        &self,
        id: AuditId,
        stream: XmipStreamId,
    ) -> Result<Option<XmipStreamRecord>> {
        self.now()?.storage.read_kept_audit_stream(id, stream)
    }

    fn archived_audit(&self, writer: &str) -> Result<Option<xcore::audit_chain::Head>> {
        self.now()?.storage.archived_audit(writer)
    }

    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<XmipStreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>> {
        self.now()?.storage.read_kept_audit_chunk(id, stream, index)
    }

    fn query(&self, query: &Query) -> Result<Vec<u128>> {
        self.now()?.storage.query(query)
    }

    /// A statement keeps what answers as it begins: the primary's own
    /// databases, or the one Storage node the client pins.
    fn pinned(&self) -> Option<Arc<dyn XmipStorage>> {
        let now = self.now().ok()?.storage;
        Some(now.pinned().unwrap_or(now))
    }
}
