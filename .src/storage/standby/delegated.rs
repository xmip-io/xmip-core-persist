//! Delegate each operation to the current primary. Local callers may reach
//! it remotely. A standby refuses incoming requests from other nodes.

use std::sync::Arc;
use std::time::Duration;

use xcore::{AuditId, JourneyId, MessageId, SecretName, StreamId};

use crate::PersistError;
use crate::storage::{
    ActOutcome, ActRecord, AdministrationKind, AdministrationRecord, AuditEntry, Claim, Claimed,
    CrossingRecord, DeadEntry, DeadQueue, DuePart, DueQueue, Durable, FailedQueue, HandOn, Head,
    HeldQueue, InstanceRecord, JourneyRecord, KeptAudit, MemberRecord, MessageRecord, Moved,
    Position, Publication, Query, Replay, Replayed, SecretEntry, SecretRecord, StreamChunk,
    StreamRecord, Turn, Waiter, XmipStorage,
};

use super::Delegated;

type Result<T> = std::result::Result<T, PersistError>;

impl XmipStorage for Delegated {
    fn claim_read(
        &self,
        queue: u128,
        at: u64,
        claim: (JourneyId, &str, u128),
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

    fn prepare_chunk(&self, piece: StreamChunk, end: Option<StreamRecord>) -> Result<()> {
        self.now()?.storage.prepare_chunk(piece, end)
    }

    fn write_chunk(&self, chunk: &StreamChunk) -> Result<()> {
        self.now()?.storage.write_chunk(chunk)
    }

    fn read_chunk(&self, s: StreamId, index: u32) -> Result<Option<StreamChunk>> {
        self.now()?.storage.read_chunk(s, index)
    }

    fn write_stream(&self, last: &StreamChunk, s: &StreamRecord) -> Result<()> {
        self.now()?.storage.write_stream(last, s)
    }

    fn read_stream(&self, s: StreamId) -> Result<Option<StreamRecord>> {
        self.now()?.storage.read_stream(s)
    }

    fn write_message(&self, message: &MessageRecord) -> Result<()> {
        self.now()?.storage.write_message(message)
    }

    fn read_message(&self, message: MessageId) -> Result<Option<MessageRecord>> {
        self.now()?.storage.read_message(message)
    }

    fn write_journey(&self, journey: &JourneyRecord) -> Result<()> {
        self.now()?.storage.write_journey(journey)
    }

    fn read_journey(&self, journey: JourneyId) -> Result<Option<JourneyRecord>> {
        self.now()?.storage.read_journey(journey)
    }

    fn publish(&self, publication: Publication) -> Result<(Vec<Claim>, Durable)> {
        self.now()?.storage.publish(publication)
    }

    fn publish_source(
        &self,
        source: Option<[u8; 32]>,
        digest: [u8; 32],
        input: Option<crate::storage::ReceiveStreams>,
        publication: crate::storage::SourceWrite,
    ) -> Result<(Option<Vec<Claim>>, Durable)> {
        self.now()?
            .storage
            .publish_source(source, digest, input, publication)
    }

    fn publish_batch(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
    ) -> Result<(Vec<Claim>, Durable)> {
        self.now()?.storage.publish_batch(parent, children)
    }

    fn stage_record(&self, parent: MessageId, chunk: StreamChunk) -> Result<()> {
        self.now()?.storage.stage_record(parent, chunk)
    }

    fn publish_inline(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
        records: Vec<StreamChunk>,
    ) -> Result<(Vec<Claim>, Durable)> {
        self.now()?
            .storage
            .publish_inline(parent, children, records)
    }

    fn turn_inline(&self, turn: &Turn, records: Vec<StreamChunk>) -> Result<bool> {
        self.now()?.storage.turn_inline(turn, records)
    }

    fn prepare_child(
        &self,
        parent: MessageId,
        index: u64,
        child: Publication,
        chunk: StreamChunk,
    ) -> Result<()> {
        self.now()?
            .storage
            .prepare_child(parent, index, child, chunk)
    }
    fn seal_children(&self, parent: MessageId, count: u64) -> Result<()> {
        self.now()?.storage.seal_children(parent, count)
    }
    fn release_children(&self) -> Result<bool> {
        self.now()?.storage.release_children()
    }

    /// Advance one FIFO page and report whether this parent still waits.
    fn release_through(&self, parent: MessageId) -> Result<bool> {
        self.now()?.storage.release_through(parent)
    }

    fn has_publication(&self, parent: MessageId) -> Result<bool> {
        self.now()?.storage.has_publication(parent)
    }

    fn renew_records(&self, parent: MessageId) -> Result<()> {
        self.now()?.storage.renew_records(parent)
    }

    fn discard_record(&self, parent: MessageId, stream: StreamId) -> Result<()> {
        self.now()?.storage.discard_record(parent, stream)
    }

    fn publish_records(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
        streams: Vec<u128>,
    ) -> Result<(Vec<Claim>, Durable)> {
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

    fn read_due(
        &self,
        queue: u128,
        part: DuePart,
        from: (u64, u64),
        most: u32,
    ) -> Result<DueQueue> {
        self.now()?.storage.read_due(queue, part, from, most)
    }

    fn read_claimed(&self, queue: u128, at: u64, journey: JourneyId) -> Result<Claimed> {
        self.now()?.storage.read_claimed(queue, at, journey)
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

    fn read_dead_message(&self, queue: u128, m: MessageId) -> Result<DeadEntry> {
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
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<Option<Claim>> {
        self.now()?.storage.claim(journey, holder, token, lease)
    }

    /// Durability outlives the loan. A stopping primary syncs before releasing it.
    fn claim_ahead(
        &self,
        journey: JourneyId,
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

    fn turn(&self, turn: &Turn) -> Result<bool> {
        self.now()?.storage.turn(turn)
    }

    fn commit_turn(&self, turn: Box<Turn>, inline: Option<Vec<StreamChunk>>) -> Result<bool> {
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
        stream: StreamId,
    ) -> Result<Option<StreamRecord>> {
        self.now()?.storage.read_kept_audit_stream(id, stream)
    }

    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<StreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>> {
        self.now()?.storage.read_kept_audit_chunk(id, stream, index)
    }

    fn write_administration(&self, record: &AdministrationRecord) -> Result<()> {
        self.now()?.storage.write_administration(record)
    }

    fn read_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<Option<AdministrationRecord>> {
        self.now()?.storage.read_administration(kind, id)
    }

    fn remove_administration(&self, kind: AdministrationKind, id: u128) -> Result<()> {
        self.now()?.storage.remove_administration(kind, id)
    }

    fn write_secret(&self, secret: &SecretRecord) -> Result<()> {
        self.now()?.storage.write_secret(secret)
    }

    fn read_secret(&self, name: &SecretName) -> Result<Option<SecretRecord>> {
        self.now()?.storage.read_secret(name)
    }

    fn list_secrets(&self) -> Result<Vec<SecretEntry>> {
        self.now()?.storage.list_secrets()
    }

    fn write_member(&self, member: &MemberRecord) -> Result<()> {
        self.now()?.storage.write_member(member)
    }

    fn read_members(&self) -> Result<Vec<MemberRecord>> {
        self.now()?.storage.read_members()
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord> {
        self.now()?.storage.ask_act(act)
    }

    fn decide_act(&self, act: u128, decided: (ActOutcome, &str)) -> Result<ActRecord> {
        self.now()?.storage.decide_act(act, decided)
    }

    fn read_acts(&self, node: &str, page: (u64, u32), open: bool) -> Result<Vec<ActRecord>> {
        self.now()?.storage.read_acts(node, page, open)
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
