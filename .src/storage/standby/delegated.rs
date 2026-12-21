//! Xmip Storage as whatever a Storage node is now: each operation asked of
//! the storage its standing answers with, decided as it is asked — its own
//! databases while it is the primary; while it is a standby, a refusal to a
//! node asking it (`StorageNode::served`), or the primary, reached over the
//! wire, for its own work (`StorageNode::reaching`).

use std::fmt;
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

/// What answers now, or why nothing does.
pub type Now = Box<dyn Fn() -> Result<Lent, PersistError> + Send + Sync>;

/// What answers one operation, and what is held while it does: a primary
/// stopping waits for every operation it lent itself to before it hands on
/// its last writes (`StorageNode::stop`).
pub struct Lent {
    pub storage: Arc<dyn XmipStorage>,
    pub held: Option<Box<dyn Send>>,
}

impl Lent {
    /// `storage`, holding nothing while it answers.
    #[must_use]
    pub fn free(storage: Arc<dyn XmipStorage>) -> Self {
        Self {
            storage,
            held: None,
        }
    }
}

impl fmt::Debug for Lent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lent")
            .field("held", &self.held.is_some())
            .finish_non_exhaustive()
    }
}

/// Xmip Storage asked of what [`Now`] says answers, operation by operation.
pub struct Delegated(pub Now);

impl fmt::Debug for Delegated {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Delegated").finish_non_exhaustive()
    }
}

impl Delegated {
    fn now(&self) -> Result<Lent, PersistError> {
        (self.0)()
    }
}

impl XmipStorage for Delegated {
    fn claim_read(
        &self,
        queue: u128,
        at: u64,
        claim: (JourneyId, &str, u128),
        lease: Duration,
        instance: Option<u128>,
    ) -> Result<Option<Box<crate::storage::Taken>>, PersistError> {
        self.now()?
            .storage
            .claim_read(queue, at, claim, lease, instance)
    }

    fn prepare_chunk(
        &self,
        piece: StreamChunk,
        end: Option<StreamRecord>,
    ) -> Result<(), PersistError> {
        self.now()?.storage.prepare_chunk(piece, end)
    }

    fn write_chunk(&self, chunk: &StreamChunk) -> Result<(), PersistError> {
        self.now()?.storage.write_chunk(chunk)
    }

    fn read_chunk(&self, s: StreamId, index: u32) -> Result<Option<StreamChunk>, PersistError> {
        self.now()?.storage.read_chunk(s, index)
    }

    fn write_stream(&self, last: &StreamChunk, s: &StreamRecord) -> Result<(), PersistError> {
        self.now()?.storage.write_stream(last, s)
    }

    fn read_stream(&self, s: StreamId) -> Result<Option<StreamRecord>, PersistError> {
        self.now()?.storage.read_stream(s)
    }

    fn write_message(&self, message: &MessageRecord) -> Result<(), PersistError> {
        self.now()?.storage.write_message(message)
    }

    fn read_message(&self, message: MessageId) -> Result<Option<MessageRecord>, PersistError> {
        self.now()?.storage.read_message(message)
    }

    fn write_journey(&self, journey: &JourneyRecord) -> Result<(), PersistError> {
        self.now()?.storage.write_journey(journey)
    }

    fn read_journey(&self, journey: JourneyId) -> Result<Option<JourneyRecord>, PersistError> {
        self.now()?.storage.read_journey(journey)
    }

    fn publish(&self, publication: Publication) -> Result<(Vec<Claim>, Durable), PersistError> {
        self.now()?.storage.publish(publication)
    }

    fn publish_batch(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        self.now()?.storage.publish_batch(parent, children)
    }

    fn stage_record(&self, parent: MessageId, chunk: StreamChunk) -> Result<(), PersistError> {
        self.now()?.storage.stage_record(parent, chunk)
    }

    fn publish_inline(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
        records: Vec<StreamChunk>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        self.now()?
            .storage
            .publish_inline(parent, children, records)
    }

    fn turn_inline(&self, turn: &Turn, records: Vec<StreamChunk>) -> Result<bool, PersistError> {
        self.now()?.storage.turn_inline(turn, records)
    }

    fn prepare_child(
        &self,
        parent: MessageId,
        index: u64,
        child: Publication,
        chunk: StreamChunk,
    ) -> Result<(), PersistError> {
        self.now()?
            .storage
            .prepare_child(parent, index, child, chunk)
    }
    fn seal_children(&self, parent: MessageId, count: u64) -> Result<(), PersistError> {
        self.now()?.storage.seal_children(parent, count)
    }
    fn release_children(&self) -> Result<bool, PersistError> {
        self.now()?.storage.release_children()
    }

    /// Advance one FIFO page and report whether this parent still waits.
    fn release_through(&self, parent: MessageId) -> Result<bool, PersistError> {
        self.now()?.storage.release_through(parent)
    }

    fn renew_records(&self, parent: MessageId) -> Result<(), PersistError> {
        self.now()?.storage.renew_records(parent)
    }

    fn discard_record(&self, parent: MessageId, stream: StreamId) -> Result<(), PersistError> {
        self.now()?.storage.discard_record(parent, stream)
    }

    fn publish_records(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
        streams: Vec<u128>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        self.now()?
            .storage
            .publish_records(parent, children, streams)
    }

    fn read_held(&self, queue: u128, from: u64, most: u32) -> Result<HeldQueue, PersistError> {
        self.now()?.storage.read_held(queue, from, most)
    }

    fn read_head(&self, queue: u128, most: u32) -> Result<Head, PersistError> {
        self.now()?.storage.read_head(queue, most)
    }

    fn read_heads(&self, queues: &[u128], most: u32) -> Result<Vec<Head>, PersistError> {
        self.now()?.storage.read_heads(queues, most)
    }

    fn read_failed(&self, queue: u128, from: u64, most: u32) -> Result<FailedQueue, PersistError> {
        self.now()?.storage.read_failed(queue, from, most)
    }

    fn read_due(
        &self,
        queue: u128,
        part: DuePart,
        from: (u64, u64),
        most: u32,
    ) -> Result<DueQueue, PersistError> {
        self.now()?.storage.read_due(queue, part, from, most)
    }

    fn read_claimed(
        &self,
        queue: u128,
        at: u64,
        journey: JourneyId,
    ) -> Result<Claimed, PersistError> {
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
    ) -> Result<Vec<Moved>, PersistError> {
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

    fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue, PersistError> {
        self.now()?.storage.read_dead(queue, from, most)
    }

    fn read_dead_message(&self, queue: u128, m: MessageId) -> Result<DeadEntry, PersistError> {
        self.now()?.storage.read_dead_message(queue, m)
    }

    fn replay(&self, replay: &Replay) -> Result<Replayed, PersistError> {
        self.now()?.storage.replay(replay)
    }

    fn claim(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<Option<Claim>, PersistError> {
        self.now()?.storage.claim(journey, holder, token, lease)
    }

    /// Lent for its answer alone: its durability outlives the loan, and a
    /// primary stopping syncs what its writer was handed before it lets go.
    fn claim_ahead(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<(Option<Claim>, Durable), PersistError> {
        self.now()?
            .storage
            .claim_ahead(journey, holder, token, lease)
    }

    fn renew(&self, claims: &[Claim], lease: Duration) -> Result<Vec<Claim>, PersistError> {
        self.now()?.storage.renew(claims, lease)
    }

    fn release(&self, claim: &Claim) -> Result<bool, PersistError> {
        self.now()?.storage.release(claim)
    }

    fn hand_on(&self, hand_on: HandOn) -> Result<(bool, Durable), PersistError> {
        self.now()?.storage.hand_on(hand_on)
    }

    fn turn(&self, turn: &Turn) -> Result<bool, PersistError> {
        self.now()?.storage.turn(turn)
    }

    fn commit_turn(
        &self,
        turn: Box<Turn>,
        inline: Option<Vec<StreamChunk>>,
    ) -> Result<bool, PersistError> {
        self.now()?.storage.commit_turn(turn, inline)
    }

    fn read_instance(&self, instance: u128) -> Result<Option<InstanceRecord>, PersistError> {
        self.now()?.storage.read_instance(instance)
    }

    fn index_process_life(
        &self,
        records: &[crate::storage::LifeIndex],
        finish: Option<u128>,
    ) -> Result<bool, PersistError> {
        self.now()?.storage.index_process_life(records, finish)
    }

    fn read_process_population(
        &self,
        definition: u128,
        day: Option<u64>,
    ) -> Result<Option<crate::storage::ProcessPopulation>, PersistError> {
        self.now()?.storage.read_process_population(definition, day)
    }

    fn read_instance_for(
        &self,
        correlations: &[u128],
        fallback: u128,
    ) -> Result<(u128, Option<InstanceRecord>), PersistError> {
        self.now()?
            .storage
            .read_instance_for(correlations, fallback)
    }

    fn read_instance_key(&self, correlation: u128) -> Result<Option<u128>, PersistError> {
        self.now()?.storage.read_instance_key(correlation)
    }

    fn read_hop(&self, hop: u128) -> Result<Option<crate::storage::HopRecord>, PersistError> {
        self.now()?.storage.read_hop(hop)
    }

    fn write_crossings(&self, crossings: &[CrossingRecord]) -> Result<(), PersistError> {
        self.now()?.storage.write_crossings(crossings)
    }

    fn read_crossings(&self) -> Result<Vec<CrossingRecord>, PersistError> {
        self.now()?.storage.read_crossings()
    }

    fn turn_summary(
        &self,
        location: &str,
        delivered: Option<u128>,
    ) -> Result<Option<Vec<u8>>, PersistError> {
        self.now()?.storage.turn_summary(location, delivered)
    }

    fn write_audit(&self, entry: &AuditEntry) -> Result<(), PersistError> {
        self.now()?.storage.write_audit(entry)
    }

    fn keep_audit(&self, most: u32, chunk: usize) -> Result<u32, PersistError> {
        self.now()?.storage.keep_audit(most, chunk)
    }

    fn read_kept_audit(&self, id: AuditId) -> Result<Option<KeptAudit>, PersistError> {
        self.now()?.storage.read_kept_audit(id)
    }

    fn read_kept_audit_stream(
        &self,
        id: AuditId,
        stream: StreamId,
    ) -> Result<Option<StreamRecord>, PersistError> {
        self.now()?.storage.read_kept_audit_stream(id, stream)
    }

    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<StreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>, PersistError> {
        self.now()?.storage.read_kept_audit_chunk(id, stream, index)
    }

    fn write_administration(&self, record: &AdministrationRecord) -> Result<(), PersistError> {
        self.now()?.storage.write_administration(record)
    }

    fn read_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<Option<AdministrationRecord>, PersistError> {
        self.now()?.storage.read_administration(kind, id)
    }

    fn remove_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<(), PersistError> {
        self.now()?.storage.remove_administration(kind, id)
    }

    fn write_secret(&self, secret: &SecretRecord) -> Result<(), PersistError> {
        self.now()?.storage.write_secret(secret)
    }

    fn read_secret(&self, name: &SecretName) -> Result<Option<SecretRecord>, PersistError> {
        self.now()?.storage.read_secret(name)
    }

    fn list_secrets(&self) -> Result<Vec<SecretEntry>, PersistError> {
        self.now()?.storage.list_secrets()
    }

    fn write_member(&self, member: &MemberRecord) -> Result<(), PersistError> {
        self.now()?.storage.write_member(member)
    }

    fn read_members(&self) -> Result<Vec<MemberRecord>, PersistError> {
        self.now()?.storage.read_members()
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord, PersistError> {
        self.now()?.storage.ask_act(act)
    }

    fn decide_act(
        &self,
        act: u128,
        decided: (ActOutcome, &str),
    ) -> Result<ActRecord, PersistError> {
        self.now()?.storage.decide_act(act, decided)
    }

    fn read_acts(
        &self,
        node: &str,
        page: (u64, u32),
        open: bool,
    ) -> Result<Vec<ActRecord>, PersistError> {
        self.now()?.storage.read_acts(node, page, open)
    }

    fn query(&self, query: &Query) -> Result<Vec<u128>, PersistError> {
        self.now()?.storage.query(query)
    }

    /// A statement keeps what answers as it begins: the primary's own
    /// databases, or the one Storage node the client pins.
    fn pinned(&self) -> Option<Arc<dyn XmipStorage>> {
        let now = self.now().ok()?.storage;
        Some(now.pinned().unwrap_or(now))
    }
}
