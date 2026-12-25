//! The Storage interface over the embedded engines and their shared committer.
use super::{
    ActOutcome, ActRecord, AdministrationKind, AdministrationRecord, Arc, AuditEntry, AuditId,
    CHUNK, Claim, DeadEntry, DeadQueue, DuePart, DueQueue, Durable, Duration, Embedded, Engine,
    FailedQueue, HandOn, Head, HeldQueue, InstanceRecord, JOURNEY, JourneyId, JourneyRecord,
    KeptAudit, MESSAGE, MessageId, MessageRecord, Moved, Op, PersistError, Position, Publication,
    Query, Replay, Replayed, STREAM, SecretEntry, SecretName, SecretRecord, StreamChunk, StreamId,
    StreamRecord, Turn, Waiter, XmipStorage, chunk_key, dead, due, nanos, row, watch,
};
use crate::storage::Reservation;
use codec::form::Form;

impl<R: Engine + 'static, A: Engine> XmipStorage for Embedded<R, A> {
    fn receive_input(&self, input: crate::storage::ReceiveInput) -> Result<bool, PersistError> {
        let done = if matches!(input, crate::storage::ReceiveInput::Retain(..)) {
            self.committer.submit(Op::ReceiveInput(input))?
        } else {
            self.committer.ahead(Op::ReceiveInput(input))?.0
        };
        match done {
            crate::storage::commit::Done::Yes(more) => Ok(more),
            _ => Err(crate::storage::record::malformed("missing Receive verdict")),
        }
    }

    fn prepare_chunk(
        &self,
        piece: StreamChunk,
        end: Option<StreamRecord>,
    ) -> Result<(), PersistError> {
        self.committer.ahead(Op::PrepareChunk(piece, end)).map(drop)
    }

    fn write_chunk(&self, chunk: &StreamChunk) -> Result<(), PersistError> {
        // The next writer batch syncs this unconditional write.
        let key = chunk_key(chunk.stream, chunk.index);
        self.runtime
            .apply_deferred(&[(CHUNK, key, Some(chunk.bytes()))])
    }

    fn read_chunk(
        &self,
        stream: StreamId,
        index: u32,
    ) -> Result<Option<StreamChunk>, PersistError> {
        self.read(CHUNK, &chunk_key(stream, index))
    }

    fn write_stream(&self, last: &StreamChunk, stream: &StreamRecord) -> Result<(), PersistError> {
        // With the last chunk, unsynced as it is: the Publication's sync
        // makes both durable. Its time is this node's.
        let written = StreamRecord {
            written_unix_nanos: row::nanos(self.clock.unix_timestamp_nanos()),
            ..*stream
        };
        let key = chunk_key(last.stream, last.index);
        let id = stream.stream.value().to_be_bytes().to_vec();
        self.runtime.apply_deferred(&[
            (CHUNK, key, Some(last.bytes())),
            (STREAM, id, Some(written.bytes())),
        ])
    }

    fn read_stream(&self, stream: StreamId) -> Result<Option<StreamRecord>, PersistError> {
        self.read(STREAM, &stream.value().to_be_bytes())
    }

    fn write_message(&self, message: &MessageRecord) -> Result<(), PersistError> {
        let key = message.message.value().to_be_bytes().to_vec();
        self.written(Op::Put(MESSAGE, key, message.bytes()))
    }

    fn read_message(&self, message: MessageId) -> Result<Option<MessageRecord>, PersistError> {
        self.read(MESSAGE, &message.value().to_be_bytes())
    }

    fn write_journey(&self, journey: &JourneyRecord) -> Result<(), PersistError> {
        let key = journey.journey.value().to_be_bytes().to_vec();
        self.written(Op::Put(JOURNEY, key, journey.bytes()))
    }

    fn read_journey(&self, journey: JourneyId) -> Result<Option<JourneyRecord>, PersistError> {
        self.read(JOURNEY, &journey.value().to_be_bytes())
    }

    fn publish(&self, publication: Publication) -> Result<(Vec<Claim>, Durable), PersistError> {
        self.held_ahead(Op::Publish(Box::new(publication)))
    }

    fn publish_source(
        &self,
        source: Option<[u8; 32]>,
        digest: [u8; 32],
        input: Option<crate::storage::ReceiveStreams>,
        publication: crate::storage::SourceWrite,
    ) -> Result<(Option<Vec<Claim>>, Durable), PersistError> {
        use crate::storage::commit::Done;
        let op = Op::PublishSource(source, digest, input, Box::new(publication));
        match self.committer.ahead(op)? {
            (Done::Claims(held), durable) => Ok((Some(held), durable)),
            (Done::Written, durable) => Ok((None, durable)),
            _ => Err(crate::storage::record::malformed("missing source receipt")),
        }
    }

    fn publish_batch(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        self.held_ahead(Op::PublishBatch(parent, children))
    }

    fn stage_record(&self, parent: MessageId, chunk: StreamChunk) -> Result<(), PersistError> {
        self.committer
            .ahead(Op::StageRecord(parent, chunk))
            .map(drop)
    }

    fn publish_inline(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
        records: Vec<StreamChunk>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        self.held_ahead(Op::PublishInline(parent, children, records))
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
        self.committer
            .ahead(Op::Prepare(parent, index, Box::new(child), chunk))
            .map(drop)
    }
    fn seal_children(&self, parent: MessageId, count: u64) -> Result<(), PersistError> {
        self.committer.submit(Op::Seal(parent, count)).map(drop)
    }
    fn release_children(&self) -> Result<bool, PersistError> {
        self.yes(Op::ReleasePage)
    }

    /// Advance one FIFO page and report whether this parent still waits.
    fn release_through(&self, parent: MessageId) -> Result<bool, PersistError> {
        self.yes(Op::ReleaseThrough(parent))
    }

    fn has_publication(&self, parent: MessageId) -> Result<bool, PersistError> {
        self.yes(Op::HasPublication(parent))
    }

    fn renew_records(&self, parent: MessageId) -> Result<(), PersistError> {
        self.committer.ahead(Op::RenewRecords(parent)).map(drop)
    }

    fn discard_record(&self, parent: MessageId, stream: StreamId) -> Result<(), PersistError> {
        self.committer
            .ahead(Op::DiscardRecord(parent, stream))
            .map(drop)
    }

    fn publish_records(
        &self,
        parent: MessageId,
        children: Vec<Publication>,
        streams: Vec<u128>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        self.held_ahead(Op::PublishRecords(parent, children, streams))
    }

    fn read_held(&self, queue: u128, from: u64, most: u32) -> Result<HeldQueue, PersistError> {
        self.places(queue, (from, most))
    }

    fn read_head(&self, queue: u128, most: u32) -> Result<Head, PersistError> {
        self.head(queue, most)
    }

    fn read_failed(&self, queue: u128, from: u64, most: u32) -> Result<FailedQueue, PersistError> {
        super::super::failed::read(&self.runtime, queue, from, most)
    }

    fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue, PersistError> {
        dead::read(&self.runtime, queue, from, most)
    }

    fn read_due(
        &self,
        queue: u128,
        part: DuePart,
        from: (u64, u64),
        most: u32,
    ) -> Result<DueQueue, PersistError> {
        let now = self.clock.unix_timestamp_nanos();
        due::read(&self.runtime, (queue, part), (from, most), now)
    }

    fn read_dead_message(
        &self,
        queue: u128,
        message: MessageId,
    ) -> Result<DeadEntry, PersistError> {
        dead::read_one(&self.runtime, queue, message)
    }

    fn wait_queues(
        &self,
        seen: &[Position],
        (bound, due): (Duration, u32),
        waiter: &Arc<Waiter>,
    ) -> Result<Vec<Moved>, PersistError> {
        let stands = |watched| self.stands(watched);
        let moved = self.watch.wait(&stands, (seen, bound), waiter)?;
        let now = self.clock.unix_timestamp_nanos();
        Ok(watch::answered(&self.runtime, moved, (due, now)))
    }

    fn replay(&self, replay: &Replay) -> Result<Replayed, PersistError> {
        self.replayed(Op::Replay(Box::new(replay.clone())))
    }

    fn claim(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<Option<Claim>, PersistError> {
        let asked = Claim::asked(journey, holder, token);
        let (decision, durable) = self.reserved_ahead(asked, lease)?;
        durable.wait()?;
        Ok(decision.into_claim())
    }

    fn reserve(&self, claim: Claim, lease: Duration) -> Result<Reservation, PersistError> {
        self.reserved(claim, lease)
    }

    fn claim_ahead(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<(Option<Claim>, Durable), PersistError> {
        let asked = Claim::asked(journey, holder, token);
        let (decision, durable) = self.reserved_ahead(asked, lease)?;
        Ok((decision.into_claim(), durable))
    }

    fn renew(&self, claims: &[Claim], lease: Duration) -> Result<Vec<Claim>, PersistError> {
        self.held(Op::Renew {
            claims: claims.to_vec(),
            lease_nanos: nanos(lease),
        })
    }

    fn release(&self, claim: &Claim) -> Result<bool, PersistError> {
        self.yes(Op::Release(claim.clone()))
    }

    fn hand_on(&self, hand_on: HandOn) -> Result<(bool, Durable), PersistError> {
        self.yes_kept(Op::HandOn(Box::new(hand_on)))
    }

    fn turn(&self, turn: &Turn) -> Result<bool, PersistError> {
        self.commit_turn(Box::new(turn.clone()), None)
    }

    fn commit_turn(
        &self,
        turn: Box<Turn>,
        inline: Option<Vec<StreamChunk>>,
    ) -> Result<bool, PersistError> {
        self.yes(match inline {
            Some(records) => Op::TurnInline(turn, records),
            None => Op::Turn(turn),
        })
    }

    fn read_instance(&self, instance: u128) -> Result<Option<InstanceRecord>, PersistError> {
        super::super::instance::read_instance(&self.runtime, instance)
    }

    fn read_process_population(
        &self,
        definition: u128,
        day: Option<u64>,
    ) -> Result<Option<super::super::ProcessPopulation>, PersistError> {
        super::super::lifecycle::read(&self.runtime, definition, day)
    }

    fn index_process_life(
        &self,
        records: &[super::super::LifeIndex],
        finish: Option<u128>,
    ) -> Result<bool, PersistError> {
        self.yes(Op::IndexProcessLife(records.to_vec(), finish))
    }

    fn read_instance_key(&self, correlation: u128) -> Result<Option<u128>, PersistError> {
        super::super::instance::read_instance_key(&self.runtime, correlation)
    }

    fn read_checkpoint(&self, key: [u8; 32]) -> Result<Option<Vec<u8>>, PersistError> {
        self.runtime.get(
            crate::storage::commit::PUBLICATION,
            &crate::storage::source::checkpoint_key(&key),
        )
    }

    fn read_hop(&self, hop: u128) -> Result<Option<super::super::HopRecord>, PersistError> {
        super::super::hop::read_hop(&self.runtime, hop)
    }

    fn write_crossings(
        &self,
        crossings: &[super::super::CrossingRecord],
    ) -> Result<(), PersistError> {
        self.crossings_written(crossings)
    }

    fn read_crossings(&self) -> Result<Vec<super::super::CrossingRecord>, PersistError> {
        self.crossings_read()
    }

    fn turn_summary(
        &self,
        location: &str,
        delivered: Option<u128>,
    ) -> Result<Option<Vec<u8>>, PersistError> {
        use super::super::commit::{sequence, turn};
        if let Some(id) = delivered {
            self.yes(Op::Delivered(location.to_owned(), id))?;
        }
        let number = sequence(&self.runtime, &turn::head(location))?;
        self.runtime.get(turn::OUTPUT, &turn::key(location, number))
    }

    fn write_audit(&self, entry: &AuditEntry) -> Result<(), PersistError> {
        self.written(Op::Audit(Box::new(entry.clone())))
    }

    fn keep_audit(&self, most: u32, chunk: usize) -> Result<u32, PersistError> {
        self.keep(most, chunk)
    }

    fn read_kept_audit(&self, id: AuditId) -> Result<Option<KeptAudit>, PersistError> {
        self.kept(id)
    }

    fn read_kept_audit_stream(
        &self,
        id: AuditId,
        stream: StreamId,
    ) -> Result<Option<StreamRecord>, PersistError> {
        self.kept_stream(id, stream)
    }

    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<StreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>, PersistError> {
        self.kept_beside(id, stream, index)
    }

    fn write_administration(&self, record: &AdministrationRecord) -> Result<(), PersistError> {
        self.administered(record.kind, record.id, Some(record.bytes()))
    }

    fn read_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<Option<AdministrationRecord>, PersistError> {
        self.administration_record(kind, id)
    }

    fn remove_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<(), PersistError> {
        self.administered(kind, id, None)
    }

    fn write_secret(&self, secret: &SecretRecord) -> Result<(), PersistError> {
        self.secret_set(secret)
    }

    fn read_secret(&self, name: &SecretName) -> Result<Option<SecretRecord>, PersistError> {
        self.secret_read(name)
    }

    fn list_secrets(&self) -> Result<Vec<SecretEntry>, PersistError> {
        self.secret_list()
    }

    fn write_member(&self, member: &super::super::MemberRecord) -> Result<(), PersistError> {
        self.member_written(member)
    }

    fn read_members(&self) -> Result<Vec<super::super::MemberRecord>, PersistError> {
        self.members_now()
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord, PersistError> {
        self.act_asked(act)
    }

    fn decide_act(&self, act: u128, said: (ActOutcome, &str)) -> Result<ActRecord, PersistError> {
        self.act_decided(act, said)
    }

    fn read_acts(
        &self,
        node: &str,
        page: (u64, u32),
        open: bool,
    ) -> Result<Vec<ActRecord>, PersistError> {
        self.acts_read(node, page, open)
    }

    fn query(&self, query: &Query) -> Result<Vec<u128>, PersistError> {
        self.searched(query)
    }
}
