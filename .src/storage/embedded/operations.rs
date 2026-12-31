//! The Storage interface over the embedded engines and their shared committer.
use super::{
    Arc, AuditEntry, AuditId, CHUNK, Claim, DeadEntry, DeadQueue, DuePart, DueQueue, Durable,
    Duration, Embedded, Engine, FailedQueue, HandOn, Head, HeldQueue, InstanceRecord, JOURNEY,
    JOURNEY_ENTRY, JOURNEY_STANDING, KeptAudit, MESSAGE, Moved, Op, PersistError, Position,
    Publication, Query, Replay, Replayed, STREAM, Turn, Waiter, XmipJourneyEntryRecord,
    XmipJourneyId, XmipJourneyRecord, XmipJourneyStandingRecord, XmipKeptJourney, XmipMessageId,
    XmipMessageRecord, XmipStorage, XmipStreamChunk, XmipStreamId, XmipStreamRecord, chunk_key,
    dead, due, entry_key, nanos, watch,
};
use crate::storage::Reservation;
use codec::form::Form;

type Result<T> = std::result::Result<T, PersistError>;

impl<R: Engine + 'static, A: Engine> XmipStorage for Embedded<R, A> {
    fn receive_input(&self, input: crate::storage::ReceiveInput) -> Result<bool> {
        self.received(input)
    }

    fn prepare_chunk(&self, piece: XmipStreamChunk, end: Option<XmipStreamRecord>) -> Result<()> {
        self.committer.ahead(Op::PrepareChunk(piece, end)).map(drop)
    }

    fn write_chunk(&self, chunk: &XmipStreamChunk) -> Result<()> {
        // The next writer batch syncs it.
        let key = chunk_key(chunk.stream, chunk.index);
        self.once(vec![(CHUNK, key, chunk.bytes())])
    }

    fn read_chunk(&self, stream: XmipStreamId, index: u32) -> Result<Option<XmipStreamChunk>> {
        self.read(CHUNK, &chunk_key(stream, index))
    }

    fn write_stream(&self, last: &XmipStreamChunk, stream: &XmipStreamRecord) -> Result<()> {
        self.stream_ended(last, stream)
    }

    fn read_stream(&self, stream: XmipStreamId) -> Result<Option<XmipStreamRecord>> {
        self.read(STREAM, &stream.value().to_be_bytes())
    }

    fn write_message(&self, message: &XmipMessageRecord) -> Result<()> {
        let key = message.message.value().to_be_bytes().to_vec();
        self.written(Op::Make(MESSAGE, key, message.bytes()))
    }

    fn read_message(&self, message: XmipMessageId) -> Result<Option<XmipMessageRecord>> {
        self.read(MESSAGE, &message.value().to_be_bytes())
    }

    fn write_journey(&self, journey: &XmipJourneyRecord) -> Result<()> {
        self.written(Op::Open(Box::new(journey.clone())))
    }

    fn read_journey(&self, journey: XmipJourneyId) -> Result<Option<XmipJourneyRecord>> {
        self.read(JOURNEY, &journey.value().to_be_bytes())
    }

    fn read_journey_standing(&self, journey: XmipJourneyId) -> Result<Option<XmipKeptJourney>> {
        let key = journey.value().to_be_bytes();
        let Some(standing) = self.read::<XmipJourneyStandingRecord>(JOURNEY_STANDING, &key)? else {
            return Ok(None);
        };
        let Some(made) = self.read(JOURNEY, &key)? else {
            return Ok(None);
        };
        // An entry once written stands, so the one the standing counts last
        // is there and is as it was, whatever is written meanwhile.
        let last = match standing.entries {
            0 => None,
            last => self.read_journey_entry(journey, last)?,
        };
        Ok(Some(XmipKeptJourney {
            journey: made,
            last,
        }))
    }

    fn read_journey_entry(
        &self,
        journey: XmipJourneyId,
        number: u32,
    ) -> Result<Option<XmipJourneyEntryRecord>> {
        self.read(JOURNEY_ENTRY, &entry_key(journey, number))
    }

    fn publish(&self, publication: Publication) -> Result<(Vec<Claim>, Durable)> {
        self.held_ahead(Op::Publish(Box::new(publication)))
    }

    fn publish_source(
        &self,
        source: Option<crate::storage::Receipt>,
        digest: [u8; 32],
        input: Option<crate::storage::XmipReceiveStreams>,
        publication: crate::storage::SourceWrite,
    ) -> Result<(Option<Vec<Claim>>, Durable)> {
        self.sourced(Op::PublishSource(
            source,
            digest,
            input,
            Box::new(publication),
        ))
    }

    fn publish_inputs(
        &self,
        inputs: Vec<crate::storage::BatchInput>,
    ) -> Result<(Vec<Claim>, Durable)> {
        self.held_ahead(Op::PublishInputs(inputs))
    }

    fn publish_batch(
        &self,
        parent: XmipMessageId,
        children: Vec<Publication>,
    ) -> Result<(Vec<Claim>, Durable)> {
        self.held_ahead(Op::PublishBatch(parent, children))
    }

    fn stage_record(&self, parent: XmipMessageId, chunk: XmipStreamChunk) -> Result<()> {
        self.committer
            .ahead(Op::StageRecord(parent, chunk))
            .map(drop)
    }

    fn publish_inline(
        &self,
        parent: XmipMessageId,
        children: Vec<Publication>,
        records: Vec<XmipStreamChunk>,
    ) -> Result<(Vec<Claim>, Durable)> {
        self.held_ahead(Op::PublishInline(parent, children, records))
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
        self.committer
            .ahead(Op::Prepare(parent, index, Box::new(child), chunk))
            .map(drop)
    }
    fn seal_children(&self, parent: XmipMessageId, count: u64) -> Result<()> {
        self.committer.submit(Op::Seal(parent, count)).map(drop)
    }
    fn release_children(&self) -> Result<bool> {
        self.yes(Op::ReleasePage)
    }

    /// Advance one FIFO page and report whether this parent still waits.
    fn release_through(&self, parent: XmipMessageId) -> Result<bool> {
        self.yes(Op::ReleaseThrough(parent))
    }

    fn has_publication(&self, parent: XmipMessageId) -> Result<bool> {
        self.yes(Op::HasPublication(parent))
    }

    fn renew_records(&self, parent: XmipMessageId) -> Result<()> {
        self.committer.ahead(Op::RenewRecords(parent)).map(drop)
    }

    fn discard_record(&self, parent: XmipMessageId, stream: XmipStreamId) -> Result<()> {
        self.committer
            .ahead(Op::DiscardRecord(parent, stream))
            .map(drop)
    }

    fn publish_records(
        &self,
        parent: XmipMessageId,
        children: Vec<Publication>,
        streams: Vec<u128>,
    ) -> Result<(Vec<Claim>, Durable)> {
        self.held_ahead(Op::PublishRecords(parent, children, streams))
    }

    fn read_held(&self, queue: u128, from: u64, most: u32) -> Result<HeldQueue> {
        self.places(queue, (from, most))
    }

    fn read_head(&self, queue: u128, most: u32) -> Result<Head> {
        self.head(queue, most)
    }

    fn read_failed(&self, queue: u128, from: u64, most: u32) -> Result<FailedQueue> {
        super::super::failed::read(&self.runtime, queue, from, most)
    }

    fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue> {
        dead::read(&self.runtime, queue, from, most)
    }

    fn read_due(
        &self,
        queue: u128,
        part: DuePart,
        from: (u64, u64),
        most: u32,
    ) -> Result<DueQueue> {
        let now = self.clock.unix_timestamp_nanos();
        due::read(&self.runtime, (queue, part), (from, most), now)
    }

    fn read_dead_message(&self, queue: u128, message: XmipMessageId) -> Result<DeadEntry> {
        dead::read_one(&self.runtime, queue, message)
    }

    fn wait_queues(
        &self,
        seen: &[Position],
        (bound, due): (Duration, u32),
        waiter: &Arc<Waiter>,
    ) -> Result<Vec<Moved>> {
        let stands = |watched| self.stands(watched);
        let moved = self.watch.wait(&stands, (seen, bound), waiter)?;
        let now = self.clock.unix_timestamp_nanos();
        Ok(watch::answered(&self.runtime, moved, (due, now)))
    }

    fn replay(&self, replay: &Replay) -> Result<Replayed> {
        self.replayed(Op::Replay(Box::new(replay.clone())))
    }

    fn claim(
        &self,
        journey: XmipJourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<Option<Claim>> {
        let asked = Claim::asked(journey, holder, token);
        let (decision, durable) = self.reserved_ahead(asked, lease)?;
        durable.wait()?;
        Ok(decision.into_claim())
    }

    fn reserve(&self, claim: Claim, lease: Duration) -> Result<Reservation> {
        self.reserved(claim, lease)
    }

    fn claim_ahead(
        &self,
        journey: XmipJourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<(Option<Claim>, Durable)> {
        let asked = Claim::asked(journey, holder, token);
        let (decision, durable) = self.reserved_ahead(asked, lease)?;
        Ok((decision.into_claim(), durable))
    }

    fn renew(&self, claims: &[Claim], lease: Duration) -> Result<Vec<Claim>> {
        self.held(Op::Renew {
            claims: claims.to_vec(),
            lease_nanos: nanos(lease),
        })
    }

    fn release(&self, claim: &Claim) -> Result<bool> {
        self.yes(Op::Release(claim.clone()))
    }

    fn hand_on(&self, hand_on: HandOn) -> Result<(bool, Durable)> {
        self.yes_kept(Op::HandOn(Box::new(hand_on)))
    }

    fn turn(&self, turn: &Turn) -> Result<bool> {
        self.commit_turn(Box::new(turn.clone()), None)
    }

    fn commit_turn(&self, turn: Box<Turn>, inline: Option<Vec<XmipStreamChunk>>) -> Result<bool> {
        self.yes(match inline {
            Some(records) => Op::TurnInline(turn, records),
            None => Op::Turn(turn),
        })
    }

    fn read_instance(&self, instance: u128) -> Result<Option<InstanceRecord>> {
        super::super::instance::read_instance(&self.runtime, instance)
    }

    fn read_process_population(
        &self,
        definition: u128,
        day: Option<u64>,
    ) -> Result<Option<super::super::ProcessPopulation>> {
        super::super::lifecycle::read(&self.runtime, definition, day)
    }

    fn index_process_life(
        &self,
        records: &[super::super::LifeIndex],
        finish: Option<u128>,
    ) -> Result<bool> {
        self.yes(Op::IndexProcessLife(records.to_vec(), finish))
    }

    fn read_instance_key(&self, correlation: u128) -> Result<Option<u128>> {
        super::super::instance::read_instance_key(&self.runtime, correlation)
    }

    fn read_checkpoint(&self, key: [u8; 32]) -> Result<Option<Vec<u8>>> {
        self.runtime.get(
            crate::storage::commit::PUBLICATION,
            &crate::storage::source::checkpoint_key(&key),
        )
    }

    fn read_hop(&self, hop: u128) -> Result<Option<super::super::HopRecord>> {
        super::super::hop::read_hop(&self.runtime, hop)
    }

    fn write_crossings(&self, crossings: &[super::super::CrossingRecord]) -> Result<()> {
        self.crossings_written(crossings)
    }

    fn read_crossings(&self) -> Result<Vec<super::super::CrossingRecord>> {
        self.crossings_read()
    }

    fn turn_summary(&self, location: &str, delivered: Option<u128>) -> Result<Option<Vec<u8>>> {
        use super::super::commit::{sequence, turn};
        if let Some(id) = delivered {
            self.yes(Op::Delivered(location.to_owned(), id))?;
        }
        let number = sequence(&self.runtime, &turn::head(location))?;
        self.runtime.get(turn::OUTPUT, &turn::key(location, number))
    }

    fn write_audit(&self, entry: &AuditEntry) -> Result<()> {
        self.written(Op::Audit(Box::new(entry.clone())))
    }

    fn keep_audit(&self, most: u32, chunk: usize) -> Result<u32> {
        self.keep(most, chunk)
    }

    fn read_kept_audit(&self, id: AuditId) -> Result<Option<KeptAudit>> {
        self.kept(id)
    }

    fn read_kept_audit_stream(
        &self,
        id: AuditId,
        stream: XmipStreamId,
    ) -> Result<Option<XmipStreamRecord>> {
        self.kept_stream(id, stream)
    }

    fn archived_audit(&self, writer: &str) -> Result<Option<xcore::audit_chain::Head>> {
        self.archived(writer)
    }

    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<XmipStreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>> {
        self.kept_beside(id, stream, index)
    }

    fn query(&self, query: &Query) -> Result<Vec<u128>> {
        self.searched(query)
    }
}
