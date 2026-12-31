//! Xmip Storage: the doorway to all storage.
//!
//! The nodes of the Storage role serve every storage operation, and every
//! other node calls them, never a database (`runtime-model.md` section 3;
//! ADR-0056, amendment 2026-10-01). [`XmipStorage`] is those operations:
//!
//! - **the runtime database**, the Ledger: write and read a Stream chunk, a
//!   Message and a Journey; write a Publication — a Message, its Journeys,
//!   those held and queued, its node's claims, its Dead Message Queue entry,
//!   its audit record — as one; read a queue oldest first, or what is due in
//!   it, or a sequence's head with when the write that moved it is durable;
//!   wait on queues until a write puts a Message in one, answered with
//!   what is due there, and on a sequence's head, an Instance or a key until
//!   a write moves it (`watch`);
//!   read and replay a node's Dead Message Queue; claim, renew and release
//!   a Message — the claim a send is taken under answered ahead of its
//!   sync, with when it is durable; hand a step on; write an audit record;
//!   write and read what each node attempted across the firewall
//!   (`crossing`);
//! - **a search** of any of them: the records one index of one table finds,
//!   in the clear (`query`, proposed 2026-10-09);
//! - **the audit keeper**, moving audit records, each with its Streams'
//!   bytes, to the audit database (ADR-0062, ADR-0070);
//! - **the administration database** ([`AdministrationStorage`]): what must be
//!   shared and kept over time, never configuration (`deployment-model.md` section 7);
//! - **the audit database**: the audit kept over time, on storage of its own.
//!
//! **Every write counts only once the database has it durably** (the owner,
//! 2026-10-01: *Safe way*): synced on an embedded Storage node, committed
//! behind a database server. A Stream chunk counts with its Publication
//! ([`XmipStorage::write_chunk`]), and a Publication once its [`Durable`]
//! says, so a receive cycle is one statement ([`statement`]).
//!
//! **An operation is all or nothing.** Where one fails half-way, nothing of
//! it is written, though the others sharing its write are.
//!
//! Three things answer to the trait: [`Embedded`], in process on a node of
//! the Storage role; [`StorageClient`], every other node's, round robin over
//! Xmip's TLS; and whatever serves a database server, which follows. Nothing
//! above them knows which it has.

mod act;
mod administration;
mod archived;
mod audit_entry;
mod audited;
#[cfg(test)]
mod authority;
mod chain;
mod claim;
mod claimed;
pub mod client;
mod columns;
mod commit;
mod crossing;
pub mod database;
mod dead;
mod debugging;
mod due;
mod durable;
mod embedded;
mod facts;
mod failed;
mod hand_on;
mod hold;
mod hop;
mod instance;
mod journey;
mod kept_audit;
mod lifecycle;
mod membership;
mod monotonic_clock;
mod operator_state;
mod origin;
mod source;
pub use source::{
    BatchInput, PRIVATE_IDLE, Receipt, ReceiveInput, SourceWrite, XmipReceiveStreams,
};
mod publication;
mod query;
mod queue;
mod record;
mod row;
pub mod schema;
mod secret;
mod server;
pub mod standby;
mod stream;
mod taken;
mod turn_read;
mod watch;
mod wire;

pub use act::{ActOutcome, ActRecord};
pub use administration::AdministrationStorage;
pub use archived::{ArchivedAudit, AuditArchive, AuditPage, INLINE_STREAM, XmipArchivedStream};
pub use audit_entry::{AuditBody, AuditEntry};
pub use audited::{Audited, XmipKeptStream};
pub use chain::{canonical_form, carried_streams, chain_digest};
pub use claim::Reservation;
pub use claimed::Claimed;
pub use client::{Reached, StorageClient, statement};
pub use crossing::CrossingRecord;
pub use dead::{
    Dead, DeadEntry, DeadQueue, Named, Replay, Replayed, XmipDeadMessage, dead_message_queue,
};
pub use due::{DuePart, DueQueue};
pub use durable::Durable;
pub use embedded::{AuditKeeper, Embedded, WRITER_KEPT};
pub use facts::{AuditFacts, XmipJourneyEntryFacts, XmipJourneyFacts, XmipMessageFacts};
pub use failed::{Failed, FailedQueue, Failure};
pub use hand_on::{HandOn, Wait};
pub use hold::{Head, Held, HeldQueue, Hold, named};
pub use hop::{Hop, HopRecord, Step, hop_id};
pub use instance::{InstanceKey, InstanceRecord, InstanceWrite, Turn};
pub use journey::XmipKeptJourney;
pub use kept_audit::KeptAudit;
pub use lifecycle::{Completions, DAY, InstanceLife, LifeIndex, LifeState, ProcessPopulation};
pub use membership::MemberRecord;
pub use operator_state::{ScopePauseRecord, SubscriptionStateRecord};
pub use publication::Publication;
pub use query::{Ask, Query, Span};
#[cfg(any(test, feature = "test-support"))]
pub use queue::gap::across_a_gap;
pub use record::{
    Claim, XmipJourneyEntryRecord, XmipJourneyRecord, XmipMessageRecord, XmipStreamChunk,
};
pub use secret::{SecretEntry, SecretRecord, StoredSecrets};
pub use server::{ALPN, HOLD, LISTENER, Peer, StorageServer};
pub use standby::{Standing, StorageNode};
pub use stream::{ChunkReader, Chunked, DIGEST, XmipStreamDigest, XmipStreamRecord};
pub use taken::{ReadWork, ReadWorkError, Taken};
pub use turn_read::TurnRead;
pub use watch::{Moved, Position, UNWAITED, Waiter, Watched};

use std::sync::Arc;
use std::time::Duration;

use xcore::{AuditId, XmipJourneyId, XmipMessageId, XmipStreamId};

use crate::PersistError;

/// Xmip Storage's operations, over whichever databases are behind them.
///
/// Every operation answers in the Storage node's own time and on its own
/// clock; a claim's lapse is the Storage node's to decide, so no two
/// claimants' clocks are ever compared. Every error is a [`PersistError`],
/// so a record that fails its authentication tag reaches the caller as
/// [`PersistError::Refused`], audited where its store found it
/// ([`crate::RefusalAudit`]; ADR-0062, ADR-0063).
pub trait XmipStorage: AdministrationStorage {
    /// Resolve an unsequenced arrival after checking its Resume reservations
    /// on the same Storage node. The turn still commits under its claim and
    /// Instance version check.
    ///
    /// # Errors
    /// A reservation, its durability barrier or the Instance could not be read.
    fn read_turn(&self, keys: &[u128], journey: u128) -> Result<TurnRead, PersistError> {
        turn_read::resolve(self, keys, journey)
    }

    /// Write a Stream chunk, replacing one of the same Stream and number:
    /// in order with every other write, and **durable with the next
    /// durable write, not on return** — on the embedded Storage node its
    /// Publication's sync covers it (`persist::Engine::apply_deferred`).
    /// Nothing is acknowledged before the Publication referring to it
    /// commits, so a receive cycle costs one sync, and a crash before
    /// Publication leaves at most chunks no Message refers to, which the
    /// sender, never acknowledged, sends again.
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn write_chunk(&self, chunk: &XmipStreamChunk) -> Result<(), PersistError>;

    /// Stage a Receive or discard one page of its private chunks.
    /// True means another discard page remains.
    /// # Errors
    /// An unsupported store or a failed write.
    fn receive_input(&self, _input: ReceiveInput) -> Result<bool, PersistError> {
        Err(PersistError::Failed {
            reason: "private Receive staging unsupported".into(),
        })
    }

    /// Append to a preparation Stream. Track incomplete output until its last chunk.
    /// # Errors
    /// Unsupported Storage, a conflicting or expired write, or a failed append.
    fn prepare_chunk(
        &self,
        _piece: XmipStreamChunk,
        _end: Option<XmipStreamRecord>,
    ) -> Result<(), PersistError> {
        Err(PersistError::Failed {
            reason: "tracked preparation output unsupported".into(),
        })
    }

    /// A Stream's chunk by its number, or `None`.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_chunk(
        &self,
        stream: XmipStreamId,
        index: u32,
    ) -> Result<Option<XmipStreamChunk>, PersistError>;

    /// Write a Stream's last chunk and the Stream's own record as one write
    /// — durable with the next durable write, as every chunk is
    /// ([`XmipStorage::write_chunk`]) — once, as its writer ends it: a
    /// Stream is written once and never changed, and every Message that
    /// refers to it, the one received and any assigned from it, refers to
    /// this one record (the owner, 2026-10-09: *A new message might refer
    /// to the same stream*). Its time is the Storage node's.
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn write_stream(
        &self,
        last: &XmipStreamChunk,
        stream: &XmipStreamRecord,
    ) -> Result<(), PersistError>;

    /// A Stream's own record — its length and its chunks — or `None`.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_stream(&self, stream: XmipStreamId) -> Result<Option<XmipStreamRecord>, PersistError>;

    /// Write a Message, replacing the last written under its identifier.
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn write_message(&self, message: &XmipMessageRecord) -> Result<(), PersistError>;

    /// A Message as last written, or `None`.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_message(
        &self,
        message: XmipMessageId,
    ) -> Result<Option<XmipMessageRecord>, PersistError>;

    /// Write a Xmip Journey: once. The same asked again writes nothing.
    ///
    /// # Errors
    ///
    /// When it cannot be written, or another is written under its identifier:
    /// a Xmip Journey is never written over.
    fn write_journey(&self, journey: &XmipJourneyRecord) -> Result<(), PersistError>;

    /// A Xmip Journey as it was made, or `None`.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_journey(
        &self,
        journey: XmipJourneyId,
    ) -> Result<Option<XmipJourneyRecord>, PersistError>;

    /// A Xmip Journey as it was made and its last entry: where it stands. Or
    /// `None`.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_journey_standing(
        &self,
        journey: XmipJourneyId,
    ) -> Result<Option<XmipKeptJourney>, PersistError>;

    /// The entry `number` of a Xmip Journey, from one, or `None` past its last.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_journey_entry(
        &self,
        journey: XmipJourneyId,
        number: u32,
    ) -> Result<Option<XmipJourneyEntryRecord>, PersistError>;

    /// Write a Publication as one atomic write: its Message, its Journeys,
    /// the ones held, the claims its node takes on them and its audit
    /// record, together, or nothing — once, by its Message. The claims its
    /// node holds of those it asked for, **answered once decided and
    /// readable, before its sync**, and when it is durable ([`Durable`]):
    /// nothing is acknowledged, and no far end sees a Message of it, before
    /// that. Asked again after a lost answer, it writes nothing and answers
    /// the claims of it its node still holds under their tokens.
    /// # Errors
    /// When it cannot be written, or its Message was published before as
    /// another Publication; nothing of it is written then.
    fn publish(&self, publication: Publication) -> Result<(Vec<Claim>, Durable), PersistError>;

    /// Commit the original, final payload and any source receipt together.
    /// A returned None means a different
    /// attempt already published the same input. Wait for durability either way.
    ///
    /// # Errors
    /// Unsupported stores, a changed payload or a failed commit leave the input unacknowledged.
    fn publish_source(
        &self,
        _source: Option<Receipt>,
        _digest: [u8; 32],
        _input: Option<XmipReceiveStreams>,
        _publication: SourceWrite,
    ) -> Result<(Option<Vec<Claim>>, Durable), PersistError> {
        Err(PersistError::Failed {
            reason: "atomic source receipts unsupported".into(),
        })
    }

    /// Every input of a batch its far end sends again whole, published in
    /// one write or not at all, in the order given. Asked again after a lost
    /// answer, it writes nothing and answers the claims its node still
    /// holds, as one Publication does ([`XmipStorage::publish`]).
    ///
    /// # Errors
    /// No input, one that cannot be published, or a failed write: nothing of
    /// any is written then.
    fn publish_inputs(
        &self,
        _inputs: Vec<BatchInput>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        Err(PersistError::Failed {
            reason: "a batch published in one write is unsupported".into(),
        })
    }

    /// Publish all validated children of one parent in input order (ADR-0031).
    /// Retry with the same parent and ordered Publications. As with a single
    /// Publication, wait for durability before acknowledging or sending.
    ///
    /// # Errors
    /// An empty, conflicting or unsupported batch, or a failed write.
    /// Never fall back to a sequence of independent writes.
    fn publish_batch(
        &self,
        _parent: XmipMessageId,
        _children: Vec<Publication>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        Err(PersistError::Failed {
            reason: "this Storage cannot publish a batch atomically".to_owned(),
        })
    }

    /// Stage one child under its parent before publication.
    /// # Errors
    /// Unsupported Storage or a failed write.
    fn stage_record(
        &self,
        _parent: XmipMessageId,
        _chunk: XmipStreamChunk,
    ) -> Result<(), PersistError> {
        Err(PersistError::Failed {
            reason: "this Storage cannot stage children".into(),
        })
    }

    /// Commit in-memory children alongside their Publications without private writes.
    /// # Errors
    /// Unsupported Storage or a rejected publication.
    fn publish_inline(
        &self,
        _parent: XmipMessageId,
        _children: Vec<Publication>,
        _records: Vec<XmipStreamChunk>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        Err(PersistError::Failed {
            reason: "inline publication unsupported".into(),
        })
    }

    /// Commit in-memory children in the same decision as the Work Process turn.
    /// # Errors
    /// Unsupported Storage or a failed turn.
    fn turn_inline(
        &self,
        _turn: &Turn,
        _records: Vec<XmipStreamChunk>,
    ) -> Result<bool, PersistError> {
        Err(PersistError::Failed {
            reason: "inline turn unsupported".into(),
        })
    }

    /// Persist one private routed child and its payload at a zero-based position.
    /// # Errors
    /// Unsupported Storage, a conflict or a failed write.
    fn prepare_child(
        &self,
        _parent: XmipMessageId,
        _index: u64,
        _child: Publication,
        _chunk: XmipStreamChunk,
    ) -> Result<(), PersistError> {
        Err(PersistError::Failed {
            reason: "child preparation unsupported".into(),
        })
    }
    /// Make a complete sequence eligible for ordered delivery in one durable write.
    /// # Errors
    /// Unsupported Storage, missing children or a failed write.
    fn seal_children(&self, _parent: XmipMessageId, _count: u64) -> Result<(), PersistError> {
        Err(PersistError::Failed {
            reason: "batch completion unsupported".into(),
        })
    }
    /// Forward a bounded page of committed children. Returns true if work was done.
    /// # Errors
    /// Unsupported Storage or a failed write.
    fn release_children(&self) -> Result<bool, PersistError> {
        Err(PersistError::Failed {
            reason: "paged publication unsupported".into(),
        })
    }

    /// Advance one FIFO page and report whether this parent still waits.
    /// # Errors
    /// Unsupported Storage or a failed page release.
    fn release_through(&self, _parent: XmipMessageId) -> Result<bool, PersistError> {
        self.release_children()
    }

    /// Has Storage committed this input Message or sealed its entire Debatch?
    ///
    /// # Errors
    /// An unavailable decision must leave the input claimed for a later retry.
    fn has_publication(&self, _message: XmipMessageId) -> Result<bool, PersistError> {
        Err(PersistError::Failed {
            reason: "publication lookup unsupported".into(),
        })
    }

    /// Keep a private batch alive during validation and routing.
    /// # Errors
    /// Unsupported Storage, an expired batch or a failed write.
    fn renew_records(&self, _parent: XmipMessageId) -> Result<(), PersistError> {
        Err(PersistError::Failed {
            reason: "this Storage cannot renew staged children".into(),
        })
    }

    /// Discard a private child. Published children are protected.
    /// # Errors
    /// Unsupported Storage or a failed write.
    fn discard_record(
        &self,
        _parent: XmipMessageId,
        _stream: XmipStreamId,
    ) -> Result<(), PersistError> {
        Err(PersistError::Failed {
            reason: "this Storage cannot stage children".into(),
        })
    }

    /// Publish children and release their private Stream markers atomically.
    ///
    /// # Errors
    /// Unsupported Storage, invalid input or a failed atomic write.
    fn publish_records(
        &self,
        _parent: XmipMessageId,
        _children: Vec<Publication>,
        _streams: Vec<u128>,
    ) -> Result<(Vec<Claim>, Durable), PersistError> {
        Err(PersistError::Failed {
            reason: "this Storage cannot publish child Streams atomically".to_owned(),
        })
    }

    /// What `queue` holds: its places, how many, and up to `most` of them
    /// from the place `from` on, oldest first, one range of its index by
    /// place. `most` zero reads no entry: its places and its first.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag: the caller tries again,
    /// and takes nothing past what it could not read.
    fn read_held(&self, queue: u128, from: u64, most: u32) -> Result<HeldQueue, PersistError>;

    /// The sequence `queue`'s first `most` places, as
    /// [`XmipStorage::read_held`] reads them from its first, and when the
    /// write that last moved its head is durable, where it is not yet: a
    /// place let go of is readable before its sync, and the next of a
    /// sequence lets its far end see nothing before the write that let it
    /// head is durable, wherever that write was asked, so the order survives
    /// any crash (the owner, 2026-11-15: *Wait for the disk*; ADR-0018,
    /// amendment 2026-11-15). `None` where no write under way moved it, as
    /// is common: nothing more is read or waited for. Where nothing answers
    /// it sooner, it is answered once that write is durable, `None` then.
    ///
    /// # Errors
    ///
    /// As [`XmipStorage::read_held`].
    fn read_head(&self, queue: u128, most: u32) -> Result<Head, PersistError>;

    /// Read independent sequence heads in the requested order, in one remote call.
    /// Each head retains the durability barrier of `read_head`.
    ///
    /// # Errors
    /// Any requested head could not be read.
    fn read_heads(&self, queues: &[u128], most: u32) -> Result<Vec<Head>, PersistError> {
        queues
            .iter()
            .map(|queue| self.read_head(*queue, most))
            .collect()
    }

    /// Acknowledge only the matching head and return the next pending Work
    /// Process summary for this exact program location (Audit ID then TOML).
    ///
    /// # Errors
    /// The delivery queue could not be read or advanced.
    fn turn_summary(
        &self,
        location: &str,
        delivered: Option<u128>,
    ) -> Result<Option<Vec<u8>>, PersistError>;

    /// `queue`'s index of failed Messages ([`Failed`]), read as `read_held` reads a queue.
    ///
    /// # Errors
    /// When it cannot be read, or fails its tag.
    fn read_failed(&self, queue: u128, from: u64, most: u32) -> Result<FailedQueue, PersistError>;

    /// `part` of `queue` by when each is due ([`DueQueue`]): up to `most`
    /// from the due time and place `from` on, a range from where its first is.
    /// # Errors
    /// When it cannot be read, or fails its tag.
    fn read_due(
        &self,
        queue: u128,
        part: DuePart,
        from: (u64, u64),
        most: u32,
    ) -> Result<DueQueue, PersistError>;

    /// Wait, for at most `bound` of `asked` — `(bound, due)` — on what
    /// `seen` names — a queue's tail or
    /// head, an Instance, a key ([`Watched`]) — each with where its waiter
    /// last saw it stand ([`Position`]): every one that stands elsewhere
    /// now, as it stands — at once where one does as the wait begins, else
    /// as soon as a write moves one, on whichever node — or none where
    /// nothing moved within `bound`, or within the longest a Storage node
    /// holds a wait ([`HOLD`]), or `waiter` was stopped or renewed
    /// (`watch`). Each queue's tail that moved comes with the first `due` of
    /// what is due in it, read as the wait is answered ([`Moved`]), so its
    /// waiter claims without a read of its own. Every waiter on one is woken
    /// by a write that moves it.
    ///
    /// # Errors
    ///
    /// Where a count cannot be read, or no Storage node answered — each
    /// that is stopping or the primary no more refuses it
    /// ([`PersistError::Standby`]), and the next is asked at once: the
    /// waiter rests its bound and asks again ([`Waiter::rest`]).
    fn wait_queues(
        &self,
        seen: &[Position],
        asked: (Duration, u32),
        waiter: &Arc<Waiter>,
    ) -> Result<Vec<Moved>, PersistError>;

    /// Wait until a Storage node serves, `within` at the longest, or until
    /// `waiter` is stopped: what one does whose operation none answered,
    /// told as a standby is promoted, and asks again then. One that runs
    /// here serves already.
    ///
    /// # Errors
    ///
    /// Where no Storage node listed is left that could say it serves.
    fn serving(&self, _within: Duration, _waiter: &Arc<Waiter>) -> Result<(), PersistError> {
        Ok(())
    }

    /// A node's Dead Message Queue, `queue` ([`dead_message_queue`]): its
    /// places, how many it holds, and up to `most` entries from the place
    /// `from` on, oldest first, as [`XmipStorage::read_held`] reads a queue.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue, PersistError>;

    /// What `queue` keeps for `message`: its entry, that it was replayed,
    /// or that it never kept one.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_dead_message(
        &self,
        queue: u128,
        message: XmipMessageId,
    ) -> Result<DeadEntry, PersistError>;

    /// Replay an entry as one atomic write: the Journeys its Message opened
    /// against the Subscriptions of now, the ones held, and its audit
    /// record written, and the entry taken out — or nothing. Asked again
    /// after a lost answer, or once another replayed it, it writes nothing
    /// and says [`Replayed::Before`].
    ///
    /// # Errors
    ///
    /// When it cannot be read or written; nothing of it is written then.
    fn replay(&self, replay: &Replay) -> Result<Replayed, PersistError>;

    /// What a Message is acted on under the claim taken on `journey`, as one
    /// request ([`Claimed`]): its place `at` in `queue` — one entry at most,
    /// as [`XmipStorage::read_held`] reads it — the Journey, the Message it
    /// holds last and the record of the Stream that Message's first Section
    /// is over, each found by what Xmip Storage keeps of it in columns. One
    /// round trip over the wire, where the reads one by one were four (open
    /// problem 46, 2026-11-12); the four reads where nothing answers it
    /// whole.
    ///
    /// # Errors
    ///
    /// When one cannot be read, or fails its tag.
    fn read_claimed(
        &self,
        queue: u128,
        at: u64,
        journey: XmipJourneyId,
    ) -> Result<Claimed, PersistError> {
        claimed::read(self, (queue, at), journey)
    }

    /// Claim the Message of `journey` for `holder` under `token` for `lease`: a
    /// conditional update — set the holder where there is none or the last
    /// one's claim has lapsed — time-limited (`runtime-model.md` section 3).
    /// The claim taken, or `None` where another holds it. A claimant that
    /// asks again under the token it holds by gets its claim back, so a
    /// request repeated after a lost answer takes nothing twice.
    ///
    /// # Errors
    ///
    /// When it cannot be read or written.
    fn claim(
        &self,
        journey: XmipJourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<Option<Claim>, PersistError>;

    /// Reserve a witness key, returning a relative delay on contention.
    /// Adapters without a clock estimate can still report a refusal.
    ///
    /// # Errors
    /// The same storage failures as a conditional claim.
    fn reserve(&self, asked: Claim, lease: Duration) -> Result<Reservation, PersistError> {
        self.claim(asked.journey, &asked.holder, asked.token, lease)
            .map(|grant| grant.map_or(Reservation::Busy(Duration::ZERO), Reservation::Granted))
    }

    /// Batch a durable claim and dependent reads, retaining each operation's
    /// boundary. A subsequent read error stays beside the claim in `Taken`;
    /// the caller must still settle or release that claim.
    ///
    /// # Errors
    /// The claim could not be answered. No read is attempted without a claim.
    fn claim_read(
        &self,
        queue: u128,
        at: u64,
        claim: (XmipJourneyId, &str, u128),
        lease: Duration,
        instance: Option<u128>,
    ) -> Result<Option<Box<Taken>>, PersistError> {
        taken::take(self, queue, at, claim, lease, instance)
    }

    /// [`XmipStorage::claim`] answered once decided and readable, before
    /// its sync, with when it is durable ([`Durable`]): a send under it lets
    /// its far end see nothing before that, and abandons what it prepared
    /// where it never is — a claim lost before it is durable is a send no
    /// far end saw (ADR-0018, amendment 2026-11-12). Asked again under its
    /// token, it is that claim, durable with the batch that took it. Where
    /// nothing answers it sooner, the claim answered once durable.
    ///
    /// # Errors
    ///
    /// As [`XmipStorage::claim`].
    fn claim_ahead(
        &self,
        journey: XmipJourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<(Option<Claim>, Durable), PersistError> {
        let claim = self.claim(journey, holder, token, lease)?;
        Ok((claim, Durable::kept()))
    }

    /// Renew every one of `claims` for `lease` from now, while the work
    /// runs, in one request: those still their holder's, renewed — a claim
    /// held to a later deadline, a retry's due time and a lease past it,
    /// keeps that deadline, never shortened — and none of those no longer
    /// their holder's, released, or lapsed and taken by another. A node
    /// renews all its claims at once, so one slow answer costs one wait,
    /// never one per claim.
    ///
    /// # Errors
    ///
    /// When it cannot be read or written.
    fn renew(&self, claims: &[Claim], lease: Duration) -> Result<Vec<Claim>, PersistError>;

    /// Give `claim` back, as a draining stop does rather than letting it
    /// lapse (ADR-0018 clause 12): `true` where it was its holder's to give.
    /// A claim given back is not a step handed on: a hand-on under it after
    /// is `false`.
    ///
    /// # Errors
    ///
    /// When it cannot be read or written.
    fn release(&self, claim: &Claim) -> Result<bool, PersistError>;

    /// Hand a step on as one atomic write: its result, the Messages it made,
    /// the Messages that go on, the queues it leaves and the places it
    /// takes, and the claim released — or kept until a due time, where the
    /// step waits — together; or nothing, and `false`, where the claim is no
    /// longer its holder's. A hand-on repeated after a lost answer is `true`
    /// and writes nothing again; one after its claim was only given back is
    /// `false`. Answered once durable, with what its batch worked for it
    /// ([`Durable::worked`]): a Message's share of the Storage node's work
    /// on its hand-on, which its own share counts (2026-11-15); nothing
    /// where the Storage node is reached over the wire, which tells none.
    ///
    /// # Errors
    ///
    /// When it cannot be read or written; nothing of it is written then.
    fn hand_on(&self, hand_on: HandOn) -> Result<(bool, Durable), PersistError>;

    /// [`Self::hand_on`], and, where it was taken, the heads of `queues` as
    /// it left them, up to `most` places of each: in one request over the
    /// wire, so what waits behind the Message handed on asks no head of its
    /// own. No head where one could not be read: its reader asks for it,
    /// and the hand-on stands.
    ///
    /// # Errors
    ///
    /// As [`Self::hand_on`].
    fn hand_on_read(
        &self,
        hand_on: HandOn,
        queues: &[u128],
        most: u32,
    ) -> Result<(bool, Durable, Vec<Head>), PersistError> {
        let (taken, durable) = self.hand_on(hand_on)?;
        let heads = if taken && !queues.is_empty() {
            self.read_heads(queues, most).unwrap_or_default()
        } else {
            Vec::new()
        };
        Ok((taken, durable, heads))
    }

    /// Hand a Work Process's turn on as one atomic write: its Message's
    /// hand-on, the Instances it moved and the correlation keys it set and
    /// let go; or nothing, and `false`, where the claim is no longer its
    /// holder's or an Instance no longer stands at the turn it was read at
    /// (`instance`).
    ///
    /// # Errors
    ///
    /// When it cannot be read or written; nothing of it is written then.
    fn turn(&self, turn: &Turn) -> Result<bool, PersistError>;

    /// Transfer a complete turn to Storage. An inline request keeps its
    /// records in the same commit, even if the list is empty. Adapters
    /// implementing only the borrowed operations retain their behaviour.
    ///
    /// # Errors
    /// As for [`Self::turn`] and [`Self::turn_inline`].
    fn commit_turn(
        &self,
        turn: Box<Turn>,
        inline: Option<Vec<XmipStreamChunk>>,
    ) -> Result<bool, PersistError> {
        match inline {
            Some(records) => self.turn_inline(&turn, records),
            None => self.turn(&turn),
        }
    }

    /// The Work Process Instance `instance`, where the Ledger keeps one.
    ///
    /// # Errors
    ///
    /// When it cannot be read.
    fn read_instance(&self, instance: u128) -> Result<Option<InstanceRecord>, PersistError>;

    /// The durable lifecycle population of one configured Work Process.
    /// `day` attaches the thirty UTC days ending there; None reads totals alone.
    /// None means no lifecycle projection has been established.
    ///
    /// # Errors
    /// When Storage cannot answer or authenticate the record.
    fn read_process_population(
        &self,
        _definition: u128,
        _day: Option<u64>,
    ) -> Result<Option<ProcessPopulation>, PersistError> {
        Ok(None)
    }

    /// Recover compact facts from retained Instances at the versions read. A
    /// completed migration may seal current-population coverage. This changes
    /// no Instance body, turn, correlation or business outcome.
    ///
    /// # Errors
    /// When Storage cannot write or the supplied facts are inconsistent.
    fn index_process_life(
        &self,
        _records: &[LifeIndex],
        _finish: Option<u128>,
    ) -> Result<bool, PersistError> {
        Err(record::malformed(
            "lifecycle backfill is not supported by this Storage",
        ))
    }

    /// The Instance the correlation key `correlation` belongs to, where one
    /// does.
    ///
    /// # Errors
    ///
    /// When it cannot be read.
    fn read_instance_key(&self, correlation: u128) -> Result<Option<u128>, PersistError>;

    /// Find the first correlated Instance, or `fallback`, with its record.
    /// A remote Storage node answers the dependent lookups in one request.
    /// The turn still compares the Instance version and keys when written.
    ///
    /// # Errors
    /// When a key or the selected record cannot be read.
    fn read_instance_for(
        &self,
        correlations: &[u128],
        fallback: u128,
    ) -> Result<(u128, Option<InstanceRecord>), PersistError> {
        for correlation in correlations {
            if let Some(instance) = self.read_instance_key(*correlation)? {
                return self
                    .read_instance(instance)
                    .map(|record| (instance, record));
            }
        }
        self.read_instance(fallback)
            .map(|record| (fallback, record))
    }

    /// The step a Message took kept as `hop` (`hop`), where the Ledger
    /// keeps one: what [`Ask::HopsOf`] and [`Ask::HopsAt`] find.
    ///
    /// # Errors
    ///
    /// When it cannot be read.
    fn read_hop(&self, hop: u128) -> Result<Option<HopRecord>, PersistError>;

    /// Read an ordered Receive Location's last committed position.
    /// # Errors
    /// Unsupported or unavailable stores must stop the reader.
    fn read_checkpoint(&self, _key: [u8; 32]) -> Result<Option<Vec<u8>>, PersistError> {
        Err(PersistError::Failed {
            reason: "Receive checkpoints unsupported".into(),
        })
    }

    /// Write each of `crossings`, each replacing the record of its key: in
    /// order with every other write, and durable with the next durable write,
    /// not on return, as a Stream chunk is ([`XmipStorage::write_chunk`]): a
    /// node's counts ride the commits it makes anyway.
    ///
    /// # Errors
    ///
    /// When it cannot be written; none of `crossings` is written then.
    fn write_crossings(&self, crossings: &[CrossingRecord]) -> Result<(), PersistError>;

    /// Every crossing record, ordered by node, direction, protocol, place and peer.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_crossings(&self) -> Result<Vec<CrossingRecord>, PersistError>;

    /// Write an audit record to the runtime database, where it is first
    /// written (ADR-0062, amendment 2026-10-01).
    ///
    /// # Errors
    ///
    /// When it cannot be written; the caller writes it to the operating
    /// system's log then (ADR-0062 clause 3).
    fn write_audit(&self, entry: &AuditEntry) -> Result<(), PersistError>;

    /// The audit keeper: move up to `most` audit records, oldest first, to
    /// the audit database, each once by its identifier, its body
    /// in chunks of `chunk` bytes — the size the runtime writes a Stream in
    /// — and each Stream it carries in chunks beside it with the Stream's
    /// record (ADR-0070; `audited`, `kept_audit`), chained in its writer's
    /// audit chain (`chain`). How many moved.
    ///
    /// # Errors
    ///
    /// When either database cannot be read or written.
    fn keep_audit(&self, most: u32, chunk: usize) -> Result<u32, PersistError>;

    /// An audit record the keeper moved, its body in chunks beside it.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_kept_audit(&self, id: AuditId) -> Result<Option<KeptAudit>, PersistError>;

    /// The Stream `stream` a kept audit record carries, as the keeper kept
    /// it — its length, its chunks, its digest — or `None` where it carries
    /// no such Stream (ADR-0070; the `audit_stream` table).
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_kept_audit_stream(
        &self,
        id: AuditId,
        stream: XmipStreamId,
    ) -> Result<Option<XmipStreamRecord>, PersistError>;

    /// A chunk of what the keeper kept beside a record in chunks — its body
    /// where `stream` is `None`, else the Stream it carries — by its number,
    /// or `None` past its last (ADR-0070). Read them through
    /// [`ChunkReader::audit_body`] and [`ChunkReader::audited`], which hold
    /// them to the length and digest the record keeps.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<XmipStreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>, PersistError>;

    /// How far `writer`'s audit chain is archived — the number and the
    /// digest of the last record taken out of the audit database — or `None`
    /// where all of it is there (ADR-0040, amendment 2026-12-28): what the
    /// first record kept is chained to.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn archived_audit(
        &self,
        writer: &str,
    ) -> Result<Option<xcore::audit_chain::Head>, PersistError>;

    /// The identifiers of the records `query` finds, up to its most, in
    /// its index's order or the reverse: one index of one table read, a
    /// name or an identifier found by equality, as its column keeps it
    /// (`schema` names the columns and the indexes). The caller reads each
    /// record as it reads any.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or an entry fails its tag.
    fn query(&self, query: &Query) -> Result<Vec<u128>, PersistError>;

    /// One statement's Xmip Storage: every operation asked through it goes
    /// to one Storage node, however many it is (the owner, 2026-10-03:
    /// *writing chunk 1 to n should be regarded as one statement, one call
    /// against one Storage node*, and the Publication and its Journeys with
    /// them). `None` where every operation already reaches one storage, as
    /// on the embedded Storage node. Take it through [`statement`].
    fn pinned(&self) -> Option<Arc<dyn XmipStorage>> {
        None
    }
}
