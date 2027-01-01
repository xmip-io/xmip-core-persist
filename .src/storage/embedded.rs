//! The embedded Storage node: its runtime, administration and audit
//! databases kept by the node itself, for a single machine and an edge
//! site, with no failover (`deployment-model.md` section 7).
//!
//! All three are persist's [`EncryptedStore`], so Xmip encrypts its own
//! files at rest itself, test nodes included (ADR-0063, amendment
//! 2026-10-01). Which engines are beneath is the program's: `RocksDB` for
//! the runtime database, always, and `SQLite` for the administration
//! database (ADR-0015, amendment 2026-10-01) and for the audit database,
//! its own store (ADR-0070, amendment 2026-10-10) — on disk for a node, in
//! memory for a Storage node under test. Every runtime write goes through
//! one writer that shares one sync among the writes waiting
//! ([`super::commit`]); an administration or audit write is its engine's
//! own, durable on return.

use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use xcore::clock::nanos;
use xcore::{AuditId, Clock, XmipJourneyId, XmipMessageId, XmipStreamId};

use super::audit_entry::AuditEntry;
use super::columns::Columns;
use super::commit::{
    CHUNK, Committer, Done, JOURNEY, JOURNEY_ENTRY, JOURNEY_STANDING, MESSAGE, Op, STREAM,
};
use super::dead::{self, DeadEntry, DeadQueue, Replay, Replayed};
use super::due::{self, DuePart, DueQueue};
use super::durable::Durable;
use super::hand_on::HandOn;
use super::hold::{Head, HeldQueue};
use super::instance::{InstanceRecord, Turn};
use super::journey::{XmipJourneyStandingRecord, XmipKeptJourney, entry_key};
use super::kept_audit::KeptAudit;
use super::publication::Publication;
use super::query::Query;
use super::record::{
    Claim, XmipJourneyEntryRecord, XmipJourneyRecord, XmipMessageRecord, XmipStreamChunk, malformed,
};
use super::row;
use super::schema::DatabaseVersion;
use super::stream::{XmipStreamRecord, chunk_key};
use super::watch::{self, Moved, Position, Waiter, Watch};
use super::{FailedQueue, XmipStorage};
use crate::{EncryptedStore, Engine, PersistError, RefusalAudit};

mod acts;
mod administered;
mod administration;
mod archiving;
mod crossing;
mod debugging;
mod epoch;
mod held;
mod keeper;
mod keeping;
mod membership;
mod opened;
mod operations;
mod records;
mod searched;
mod secrets;
mod shown;
mod submitted;
mod versioned;
mod watched;

pub use keeping::AuditKeeper;
pub use opened::WRITER_KEPT;

/// The embedded Storage node's three databases, and the one writer to the
/// first. The audit database is on the administration database's engine,
/// a store of its own.
pub struct Embedded<R: Engine + 'static, A: Engine> {
    runtime: Arc<EncryptedStore<R>>,
    administration: EncryptedStore<A>,
    audit: EncryptedStore<A>,
    committer: Committer,
    /// Each database's searchable columns (`super::columns`): the
    /// runtime database's shared with its writer, the administration
    /// and audit databases' stamped by `clock`.
    runtime_columns: Arc<Columns>,
    administration_columns: Columns,
    audit_columns: Columns,
    clock: Arc<dyn Clock>,
    /// One writer to the administration database at a time in this
    /// process, so a record's index entries are replaced by the write
    /// that replaces it.
    administering: Mutex<()>,
    /// One audit keeper at a time in this process, the audit database's one
    /// writer, and the number of the first record it has not kept.
    keeping: Mutex<u64>,
    /// The schema version each database holds, brought to this build's as
    /// it opened (`versioned`).
    versions: [DatabaseVersion; 3],
    /// The Storage epoch it is the primary in: the high half of every
    /// claim's fence ([`Embedded::in_epoch`]).
    epoch: Arc<AtomicU64>,
    /// Who waits on which queue, told by its writer (`super::watch`).
    watch: Arc<Watch>,
    /// The most bytes of the records it wrote its writer keeps.
    kept: Arc<AtomicUsize>,
    standbys: AtomicU64, // who follows it, its changes counted (`watched`)
    /// Where its audit goes once kept its window, and which waits for it.
    archiving: archiving::Archiving,
}

impl<R: Engine + 'static, A: Engine> Embedded<R, A> {
    /// One event of maintenance: the next page of a sealed Debatch's
    /// children published, and the oldest receipt past its window retired.
    /// Whether a page was published, so another may follow.
    pub(super) fn maintain(&self) -> Result<bool, PersistError> {
        match self.committer.ahead(Op::Maintenance)?.0 {
            Done::Yes(more) => Ok(more),
            _ => Err(malformed("the writer answered no maintenance")),
        }
    }

    /// Every wait on its queues refused from now on, `why`, the one under
    /// way among them, and its audit keeper ended: as a Storage node of several is the primary no more,
    /// so each node waiting asks the next at once (`super::watch`).
    pub(crate) fn refuse_waits(&self, why: &str) {
        self.end_audit();
        self.watch.refuse(why);
    }

    /// Its audit keeper ended, once the page under way is kept.
    pub(crate) fn end_audit(&self) {
        self.committer.recorded.end();
    }

    /// Each record its three databases refuse told to `audit`, whoever asked
    /// for it.
    pub fn audit_refusals(&self, audit: &Arc<dyn RefusalAudit>) {
        self.runtime.audit_refusals(Arc::clone(audit));
        self.administration.audit_refusals(Arc::clone(audit));
        self.audit.audit_refusals(Arc::clone(audit));
    }

    /// At most `most` of what no node waits on now kept where its writer
    /// left it (`super::watch`): its `[tuning] storage_unwaited`.
    pub fn keep_unwaited(&self, most: usize) {
        self.watch.keep_unwaited(most);
    }
}

#[cfg(test)]
mod tests {
    use codec::form::Form;
    mod debugging;
    mod lifecycle;
    use super::*;
    use crate::fixture::Memory;
    use crate::fixture::crowd::entry;
    use crate::storage::columns::KEPT_AUDIT;
    use crate::storage::commit::{AUDIT, KEPT, sequence};
    use crate::storage::operator_state::tests::paused;
    use crate::storage::{
        AdministrationStorage, AuditFacts, SubscriptionStateRecord, XmipJourneyFacts,
        XmipMessageFacts,
    };
    use secret::{Held, KekName};
    use std::assert_matches;
    use xcore::clock::Stepped;

    type Node = Embedded<Memory, Memory>;

    /// The scope of the test cluster's node at `place`: a claim's holder.
    fn holder(place: usize) -> String {
        configure::fixture::test_cluster().node_scope(place)
    }

    fn node() -> (Node, Arc<Stepped>) {
        let keys = Held::new(secret::fixture::Memory::default());
        let kek = KekName::new("storage").expect("name");
        let clock = Arc::new(Stepped::default());
        let node = Embedded::over(
            EncryptedStore::open(Memory::default(), &keys, &kek).expect("runtime"),
            EncryptedStore::open(Memory::default(), &keys, &kek).expect("administration"),
            EncryptedStore::open(Memory::default(), &keys, &kek).expect("audit"),
            Arc::clone(&clock) as Arc<dyn Clock>,
        )
        .expect("node");
        (node, clock)
    }

    const LEASE: Duration = Duration::from_secs(30);
    const JOURNEY_ID: XmipJourneyId = XmipJourneyId::new(0x0199_0000_0000_7000_8000_0000_0000_0001);

    fn journey(id: XmipJourneyId, body: &[u8]) -> XmipJourneyRecord {
        XmipJourneyRecord {
            journey: id,
            body: body.to_vec(),
            facts: XmipJourneyFacts::default(),
        }
    }

    #[test]
    fn a_shared_reader_takes_each_chunk_whole_and_holds_the_stream_to_its_length() {
        use super::super::{ChunkReader, Chunked};
        use std::io::Read as _;
        let (node, _) = node();
        let stream = XmipStreamId::new(12);
        for (index, bytes) in [(0, &b"ISA*00*"[..]), (1, &b"GS*IN"[..])] {
            node.write_chunk(&XmipStreamChunk {
                stream,
                index,
                bytes: bytes.to_vec().into(),
            })
            .expect("chunk");
        }
        let node: Arc<dyn XmipStorage> = Arc::new(node);
        let mut whole = ChunkReader::shared(Arc::clone(&node), Chunked::Ledger(stream), 12);
        assert_eq!(
            whole.next_chunk().expect("first"),
            Some(b"ISA*00*".to_vec().into())
        );
        assert_eq!(
            whole.next_chunk().expect("second"),
            Some(b"GS*IN".to_vec().into())
        );
        assert_eq!(whole.next_chunk().expect("its end"), None);
        let mut short = ChunkReader::shared(node, Chunked::Ledger(stream), 13);
        let mut piece = [0u8; 4];
        short.read_exact(&mut piece).expect("a piece");
        assert_eq!(
            short.next_chunk().expect("the rest"),
            Some(b"00*".to_vec().into())
        );
        assert_eq!(
            short.next_chunk().expect("second"),
            Some(b"GS*IN".to_vec().into())
        );
        let refused = short.next_chunk().expect_err("13 kept, 12 there");
        assert_eq!(refused.kind(), std::io::ErrorKind::InvalidData);
    }

    /// The owner, 2026-12-31: what could have been changed proves nothing.
    #[test]
    fn a_stream_a_message_and_a_journey_are_written_once_and_never_over() {
        let (node, _) = node();
        let stream = XmipStreamId::new(4);
        let chunk = |bytes: &[u8]| XmipStreamChunk {
            stream,
            index: 0,
            bytes: bytes.to_vec().into(),
        };
        let ended = |length| XmipStreamRecord {
            stream,
            length,
            chunks: 1,
            digest: [1; super::super::DIGEST],
            written_unix_nanos: 0,
        };
        let message = |body: &[u8]| XmipMessageRecord {
            message: XmipMessageId::new(5),
            body: body.to_vec(),
            facts: XmipMessageFacts::default(),
        };
        // Asked again as it is, after an answer that was lost: taken.
        for _ in 0..2 {
            node.write_stream(&chunk(b"kept"), &ended(4)).expect("kept");
            node.write_message(&message(b"kept")).expect("kept");
            node.write_journey(&journey(JOURNEY_ID, b"kept"))
                .expect("kept");
        }
        let refused = [
            node.write_chunk(&chunk(b"over")),
            node.write_stream(&chunk(b"over"), &ended(4)),
            node.write_stream(&chunk(b"kept"), &ended(5)),
            node.write_message(&message(b"over")),
            node.write_journey(&journey(JOURNEY_ID, b"over")),
        ];
        for refused in refused {
            let why = refused.expect_err("never written over").to_string();
            assert!(why.contains("never written over"), "{why}");
        }
        assert_eq!(
            node.read_chunk(stream, 0).expect("read"),
            Some(chunk(b"kept"))
        );
        assert_eq!(node.read_stream(stream).expect("read"), Some(ended(4)));
        let read = node.read_message(XmipMessageId::new(5)).expect("read");
        assert_eq!(read, Some(message(b"kept")));
        let read = node.read_journey(JOURNEY_ID).expect("read");
        assert_eq!(read.map(|read| read.body), Some(b"kept".to_vec()));
    }

    #[test]
    fn what_is_written_is_read_back_and_what_is_not_is_none() {
        let (node, _) = node();
        let chunk = XmipStreamChunk {
            stream: XmipStreamId::new(4),
            index: 1,
            bytes: b"<Order/>".to_vec().into(),
        };
        node.write_chunk(&chunk).expect("chunk");
        assert_eq!(
            node.read_chunk(XmipStreamId::new(4), 1).expect("read"),
            Some(chunk.clone())
        );
        assert_eq!(
            node.read_chunk(XmipStreamId::new(4), 0).expect("read"),
            None
        );
        let ended = XmipStreamRecord {
            stream: XmipStreamId::new(4),
            length: 9,
            chunks: 2,
            digest: [1; super::super::DIGEST],
            written_unix_nanos: 0,
        };
        let last = XmipStreamChunk { index: 2, ..chunk };
        node.write_stream(&last, &ended).expect("ended");
        assert_eq!(
            node.read_chunk(XmipStreamId::new(4), 2).expect("read"),
            Some(last)
        );
        let kept = node.read_stream(XmipStreamId::new(4)).expect("read");
        assert_eq!(kept, Some(ended), "its time the Storage node's, here zero");
        assert_eq!(node.read_stream(XmipStreamId::new(5)).expect("read"), None);
        let message = XmipMessageRecord {
            message: XmipMessageId::new(5),
            body: b"context".to_vec(),
            facts: XmipMessageFacts::default(),
        };
        node.write_message(&message).expect("message");
        assert_eq!(
            node.read_message(XmipMessageId::new(5)).expect("read"),
            Some(message)
        );
        node.write_journey(&journey(JOURNEY_ID, b"open"))
            .expect("journey");
        let read = node.read_journey(JOURNEY_ID).expect("read");
        assert_eq!(read, Some(journey(JOURNEY_ID, b"open")));
        let pause = paused(6, "a node");
        for pause in [&paused(7, "another"), &pause, &pause] {
            node.write_scope_pause(pause).expect("paused");
        }
        let kept = || node.read_scope_pauses("a node").expect("read");
        assert_eq!(kept(), [pause], "its node's alone, once");
        node.remove_scope_pause(6).expect("resumed");
        assert_eq!(kept(), []);
        let state = SubscriptionStateRecord {
            subscription: 8,
            paused: true,
            ..SubscriptionStateRecord::default()
        };
        node.write_subscription_state(&state).expect("written");
        let kept = node.read_subscription_state(8).expect("read");
        assert_eq!(kept, Some(state));
        assert_eq!(node.read_subscription_state(6).expect("read"), None);
    }

    #[test]
    fn of_two_claimants_one_wins_and_asking_again_takes_nothing_twice() {
        let (node, _) = node();
        let first = node.claim(JOURNEY_ID, &holder(0), 1, LEASE);
        let first = first.expect("claimed").expect("taken");
        let second = node.claim(JOURNEY_ID, &holder(1), 2, LEASE);
        assert_eq!(second.expect("claimed"), None);
        let again = node.claim(JOURNEY_ID, &holder(0), 1, LEASE);
        assert_eq!(again.expect("claimed"), Some(first));
    }

    #[test]
    fn witness_remaining_time_follows_renewals_and_never_grants_at_the_boundary() {
        use crate::storage::Reservation;
        let (node, clock) = node();
        let owner = node
            .claim(JOURNEY_ID, &holder(0), 1, LEASE)
            .expect("claim")
            .expect("held");
        let reserve = || {
            node.reserve(Claim::asked(JOURNEY_ID, &holder(1), 2), LEASE)
                .expect("decision")
        };
        let tick = Duration::from_nanos(1);
        clock.pass(LEASE / 2);
        assert_eq!(reserve(), Reservation::Busy(LEASE / 2 + tick));
        let renewed = node.renew(&[owner], LEASE).expect("renew");
        assert_eq!(renewed.len(), 1);
        assert_eq!(reserve(), Reservation::Busy(LEASE + tick));
        clock.pass(LEASE);
        assert_eq!(reserve(), Reservation::Busy(tick));
        clock.pass(tick);
        assert_matches!(reserve(), Reservation::Granted(_));
    }

    #[test]
    fn a_lapsed_claim_is_taken_over_and_its_old_holder_can_neither_renew_nor_hand_on() {
        let (node, clock) = node();
        let old = node
            .claim(JOURNEY_ID, &holder(0), 1, LEASE)
            .expect("claimed")
            .expect("taken");
        clock.pass(Duration::from_secs(10));
        let renewed = node
            .renew(std::slice::from_ref(&old), LEASE)
            .expect("renewed")
            .pop()
            .expect("still held");
        assert_eq!(renewed.until_unix_nanos, 40_000_000_000);
        clock.pass(Duration::from_secs(41));
        let new = node
            .claim(JOURNEY_ID, &holder(1), 2, LEASE)
            .expect("claimed")
            .expect("lapsed");
        assert_eq!(new.holder, holder(1));
        assert_eq!(old.fence, 1, "the first holder, in epoch zero");
        assert_eq!(new.fence, 2, "the fence grows with every holder");
        assert_eq!(
            node.renew(std::slice::from_ref(&old), LEASE)
                .expect("renew"),
            []
        );
        let late = HandOn {
            claim: old.clone(),
            result: entry(JOURNEY_ID, 1, b"by the old holder"),
            messages: Vec::new(),
            next: Vec::new(),
            leaves: Vec::new(),
            queued: Vec::new(),
            requeued: Vec::new(),
            failed: None,
            cleared: Vec::new(),
            waits: None,
            kept_for_nanos: None,
            audit: None,
            hop: None,
        };
        assert!(!node.hand_on(late).expect("hand-on").0);
        assert_eq!(node.read_journey(JOURNEY_ID).expect("read"), None);
        assert!(!node.release(&old).expect("release"));
        assert!(node.release(&new).expect("release"));
        let freed = node
            .claim(JOURNEY_ID, &holder(2), 3, LEASE)
            .expect("claimed");
        assert_matches!(freed, Some(_), "a release frees it at once");
    }

    #[test]
    fn a_new_epoch_fences_above_every_fence_before_it_and_a_stale_fence_is_refused() {
        let (node, clock) = node();
        let mut fences = Vec::new();
        for (token, epoch) in [(1, 0), (2, 0), (3, 4), (4, 4), (5, 5)] {
            node.in_epoch(epoch);
            let held = node
                .claim(JOURNEY_ID, &holder(0), token, LEASE)
                .expect("claimed")
                .expect("taken");
            fences.push(held.fence);
            clock.pass(Duration::from_secs(31));
        }
        assert!(fences.windows(2).all(|w| w[0] < w[1]), "{fences:?}");
        assert_eq!(fences[2] >> 32, 4, "the epoch in the high half");
        assert_eq!(fences[2] & u64::from(u32::MAX), 3, "the third holder");
        node.in_epoch(3);
        let later = node
            .claim(JOURNEY_ID, &holder(1), 6, LEASE)
            .expect("claimed")
            .expect("lapsed");
        assert!(later.fence > fences[4], "an epoch never goes back");
        let mut stale = later;
        stale.fence -= 1;
        assert_eq!(node.renew(&[stale], LEASE).expect("renew"), []);
    }

    #[test]
    fn a_renewal_answered_after_a_retry_was_kept_never_shortens_its_backoff() {
        let (node, clock) = node();
        node.write_journey(&journey(JOURNEY_ID, b"to send"))
            .expect("written");
        let other = XmipJourneyId::new(2);
        let claims = [
            node.claim(JOURNEY_ID, &holder(0), 1, LEASE)
                .expect("claimed")
                .expect("taken"),
            node.claim(other, &holder(0), 2, LEASE)
                .expect("claimed")
                .expect("taken"),
        ];
        let kept = HandOn {
            claim: claims[0].clone(),
            result: entry(JOURNEY_ID, 1, b"recovering"),
            messages: Vec::new(),
            next: Vec::new(),
            leaves: Vec::new(),
            queued: Vec::new(),
            requeued: Vec::new(),
            failed: None,
            cleared: Vec::new(),
            waits: None,
            kept_for_nanos: Some(300_000_000_000),
            audit: None,
            hop: None,
        };
        assert!(node.hand_on(kept).expect("kept to its due time").0);
        assert!(node.release(&claims[1]).expect("given back"));

        // The renewal asked before the hand-on, answered after it.
        let renewed = node.renew(&claims, LEASE).expect("renewed");

        assert_eq!(renewed.len(), 1, "the one given back is not renewed");
        assert_eq!(renewed[0].until_unix_nanos, 300_000_000_000);
        clock.pass(Duration::from_secs(31));
        let early = node.claim(JOURNEY_ID, &holder(1), 9, LEASE).expect("asked");
        assert_eq!(
            early, None,
            "no other node takes it before its backoff ends"
        );
    }

    #[test]
    fn a_hand_on_writes_its_result_what_it_made_and_what_follows_and_lets_go_together() {
        let (node, _) = node();
        node.write_journey(&journey(JOURNEY_ID, b"to route"))
            .expect("written");
        let claim = node
            .claim(JOURNEY_ID, &holder(0), 1, LEASE)
            .expect("claimed")
            .expect("taken");
        let next = XmipJourneyId::new(0x0199_0000_0000_7000_8000_0000_0000_0002);
        let hand_on = HandOn {
            claim,
            result: entry(JOURNEY_ID, 1, b"routed"),
            messages: vec![XmipMessageRecord {
                message: XmipMessageId::new(9),
                body: b"generation 2".to_vec(),
                facts: XmipMessageFacts::default(),
            }],
            next: vec![journey(next, b"to send")],
            leaves: Vec::new(),
            queued: Vec::new(),
            requeued: Vec::new(),
            failed: None,
            cleared: Vec::new(),
            waits: None,
            kept_for_nanos: None,
            audit: None,
            hop: None,
        };
        let (taken, durable) = node.hand_on(hand_on.clone()).expect("handed on");
        assert!(taken);
        assert_eq!(durable.told(), Some(true), "answered once durable");
        assert!(
            durable.worked() > Duration::ZERO,
            "what its batch worked for it"
        );
        assert_eq!(
            node.read_journey_entry(JOURNEY_ID, 1).expect("read"),
            Some(hand_on.result.clone())
        );
        assert_eq!(
            node.read_journey(next).expect("read"),
            Some(journey(next, b"to send"))
        );
        assert_matches!(node.read_message(XmipMessageId::new(9)), Ok(Some(_)));
        assert!(
            node.hand_on(hand_on).expect("asked again").0,
            "a lost answer"
        );
        let taken = node
            .claim(JOURNEY_ID, &holder(1), 2, LEASE)
            .expect("claimed");
        assert_matches!(taken, Some(_), "the claim went with the hand-on");
    }

    #[test]
    fn claimants_racing_from_many_threads_leave_one_holder() {
        let (node, _) = node();
        let node = Arc::new(node);
        let winners: usize = (0..16u128)
            .map(|token| {
                let node = Arc::clone(&node);
                std::thread::spawn(move || {
                    node.claim(JOURNEY_ID, &format!("node-{token}"), token, LEASE)
                        .expect("claimed")
                        .is_some()
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|racer| usize::from(racer.join().expect("racer")))
            .sum();
        assert_eq!(winners, 1);
    }

    #[test]
    fn a_publication_writes_its_message_its_journeys_and_its_audit_together() {
        let (node, _) = node();
        let publication = Publication {
            message: XmipMessageRecord {
                message: XmipMessageId::new(7),
                body: b"order".to_vec(),
                facts: XmipMessageFacts::default(),
            },
            journeys: vec![
                journey(JOURNEY_ID, b"to billing"),
                journey(XmipJourneyId::new(8), b"x"),
            ],
            held: Vec::new(),
            dead: None,
            audit: AuditEntry {
                id: AuditId::new(9),
                body: b"published".to_vec(),
                audited: None,
                facts: AuditFacts::default(),
            },
            claims: Vec::new(),
            lease_nanos: 0,
            hop: None,
        };
        node.publish(publication.clone()).expect("published");
        assert_eq!(
            node.read_message(XmipMessageId::new(7)).expect("read"),
            Some(publication.message.clone())
        );
        for written in &publication.journeys {
            let read = node.read_journey(written.journey).expect("read");
            assert_eq!(read.as_ref(), Some(written));
        }
        assert_eq!(node.keep_audit(10, 4096).expect("kept"), 1);
        let kept = crate::fixture::kept_as_written(&node, AuditId::new(9));
        assert_eq!(kept, Some(publication.audit));
    }

    /// A Publication holding the Message of the Journey `id` in `queue`.
    fn holding(queue: u128, id: u128) -> Publication {
        Publication {
            message: XmipMessageRecord {
                message: XmipMessageId::new(id),
                body: b"order".to_vec(),
                facts: XmipMessageFacts::default(),
            },
            journeys: vec![journey(XmipJourneyId::new(id), b"held")],
            held: vec![super::super::Hold {
                queue,
                journey: XmipJourneyId::new(id),
                body: id.to_be_bytes().to_vec(),
            }],
            dead: None,
            audit: AuditEntry {
                id: AuditId::new(id),
                body: b"published".to_vec(),
                audited: None,
                facts: AuditFacts::default(),
            },
            claims: Vec::new(),
            lease_nanos: 0,
            hop: None,
        }
    }

    /// A Publication of the Message `id` that matched nothing, kept in the
    /// Dead Message Queue `queue`.
    fn unmatched(queue: u128, id: u128) -> Publication {
        Publication {
            message: XmipMessageRecord {
                message: XmipMessageId::new(id),
                body: b"invoice".to_vec(),
                facts: XmipMessageFacts::default(),
            },
            journeys: Vec::new(),
            held: Vec::new(),
            dead: Some(super::super::XmipDeadMessage {
                queue,
                message: XmipMessageId::new(id),
                stream: XmipStreamId::new(id),
                location: "a Receive Location".to_string(),
                promoted: vec![super::super::Named::new("MessageType", "Invoice")],
                declines: vec![super::super::Named::new("orders", "MessageType is Invoice")],
                body: b"facts".to_vec(),
                ..super::super::XmipDeadMessage::default()
            }),
            audit: AuditEntry {
                id: AuditId::new(id),
                body: b"published".to_vec(),
                audited: None,
                facts: AuditFacts::default(),
            },
            claims: Vec::new(),
            lease_nanos: 0,
            hop: None,
        }
    }

    /// The Replay of the Message `id` in `queue`, creating one Journey, its
    /// Message held in the Subscription queue `held`.
    fn replaying(queue: u128, id: u128, held: u128) -> Replay {
        let opened = XmipJourneyId::new(id + 1000);
        Replay {
            queue,
            message: XmipMessageId::new(id),
            journeys: vec![journey(opened, b"replayed")],
            held: vec![super::super::Hold {
                queue: held,
                journey: opened,
                body: b"facts".to_vec(),
            }],
            audit: AuditEntry {
                id: AuditId::new(id + 1000),
                body: b"replayed".to_vec(),
                audited: None,
                facts: AuditFacts::default(),
            },
        }
    }

    #[test]
    fn a_message_nothing_matched_is_kept_with_its_entry_and_listed_oldest_first_in_pages() {
        let (node, _) = node();
        for id in 1..=5u128 {
            node.publish(unmatched(7, id)).expect("published");
        }
        node.publish(unmatched(7, 3))
            .expect("asked again: kept once");
        node.publish(unmatched(8, 9)).expect("another node's queue");
        let first = node.read_dead(7, 0, 2).expect("read");
        let places: Vec<u64> = first.dead.iter().map(|dead| dead.sequence).collect();
        assert_eq!((first.first, first.next, first.count), (0, 5, 5));
        assert_eq!(places, [0, 1]);
        let next = node.read_dead(7, places[1] + 1, 2).expect("the next page");
        let messages: Vec<XmipMessageId> =
            next.dead.iter().map(|dead| dead.message.message).collect();
        assert_eq!(messages, [XmipMessageId::new(3), XmipMessageId::new(4)]);
        let last = node.read_dead(7, 4, 2).expect("the last page");
        assert_eq!(last.dead.len(), 1);
        assert_eq!(node.read_dead(8, 0, 10).expect("read").count, 1);

        let one = node
            .read_dead_message(7, XmipMessageId::new(2))
            .expect("read");
        let DeadEntry::Kept(one) = one else {
            panic!("kept: {one:?}");
        };
        assert_eq!(one.message.declines[0].name, "orders");
        assert_eq!(one.message.promoted[0].value, "Invoice");
        assert_eq!(
            node.read_message(XmipMessageId::new(2)).expect("read"),
            Some(unmatched(7, 2).message),
            "the Message with it"
        );
        let stranger = node
            .read_dead_message(7, XmipMessageId::new(99))
            .expect("read");
        assert_eq!(stranger, DeadEntry::Never);
    }

    #[test]
    fn a_replay_writes_its_journeys_and_takes_the_entry_out_once() {
        let (node, _) = node();
        node.publish(unmatched(7, 1)).expect("published");
        node.publish(unmatched(7, 2)).expect("published");
        assert_eq!(node.keep_audit(10, 4096).expect("kept"), 2);
        let replay = replaying(7, 1, 5);
        assert_eq!(node.replay(&replay).expect("replayed"), Replayed::Now);
        assert_eq!(
            node.read_journey(XmipJourneyId::new(1001)).expect("read"),
            Some(journey(XmipJourneyId::new(1001), b"replayed"))
        );
        let held = node.read_held(5, 0, 10).expect("read");
        assert_eq!(held.held[0].hold.journey, XmipJourneyId::new(1001));
        let queue = node.read_dead(7, 0, 10).expect("read");
        assert_eq!((queue.first, queue.count), (1, 1), "taken out");
        let replayed = node
            .read_dead_message(7, XmipMessageId::new(1))
            .expect("read");
        assert_eq!(replayed, DeadEntry::Replayed);
        assert_eq!(
            node.keep_audit(10, 4096).expect("kept"),
            1,
            "the Replay audited"
        );

        // Asked again after a lost answer, and again with Journeys of its
        // own: nothing written twice.
        let again = Replay {
            journeys: vec![journey(XmipJourneyId::new(77), b"again")],
            ..replaying(7, 1, 5)
        };
        assert_eq!(node.replay(&again).expect("asked again"), Replayed::Before);
        assert_eq!(
            node.read_journey(XmipJourneyId::new(77)).expect("read"),
            None
        );
        assert_eq!(node.read_held(5, 0, 10).expect("read").count, 1);
        assert_eq!(
            node.keep_audit(10, 4096).expect("kept"),
            0,
            "not audited twice"
        );
        node.publish(unmatched(7, 1))
            .expect("its Publication asked again");
        assert_eq!(
            node.read_dead(7, 0, 10).expect("read").count,
            1,
            "not kept again"
        );
        let never = replaying(7, 42, 5);
        assert_eq!(node.replay(&never).expect("asked"), Replayed::Absent);
    }

    #[test]
    fn a_debatch_cannot_release_a_routed_child_if_the_dead_queue_write_fails() {
        use super::super::commit::DEAD_PLACES;
        use super::super::queue::places_key;
        let (node, _) = node();
        let parent = XmipMessageId::new(9);
        let children = vec![holding(5, 2), unmatched(7, 1)];
        node.keep_written(0);
        node.runtime()
            .put(DEAD_PLACES, &places_key(7), b"torn")
            .expect("torn");
        assert!(node.publish_batch(parent, children.clone()).is_err());
        assert_eq!(node.read_held(5, 0, 10).expect("held").count, 0);
        assert_eq!(node.keep_audit(10, 4096).expect("audit"), 0);
        for child in &children {
            assert_eq!(
                node.read_message(child.message.message).expect("read"),
                None
            );
        }
        node.runtime()
            .remove(DEAD_PLACES, &places_key(7))
            .expect("mended");
        for _ in 0..2 {
            let (_, durable) = node.publish_batch(parent, children.clone()).expect("retry");
            durable.wait().expect("durable");
        }
        assert_eq!(node.read_held(5, 0, 10).expect("held").count, 1);
        assert_eq!(node.read_dead(7, 0, 10).expect("dead").count, 1);
        assert_eq!(node.keep_audit(10, 4096).expect("audit"), 2);
    }

    #[test]
    fn an_unmatched_publication_that_fails_midway_keeps_neither_message_nor_entry() {
        use super::super::commit::DEAD_PLACES;
        use super::super::queue::places_key;
        let (node, _) = node();
        // Its writer keeps nothing: it reads what is torn beneath it.
        node.keep_written(0);
        node.runtime()
            .put(DEAD_PLACES, &places_key(7), b"torn")
            .expect("torn");
        assert_matches!(node.publish(unmatched(7, 1)), Err(_));
        assert_eq!(
            node.read_message(XmipMessageId::new(1)).expect("read"),
            None
        );
        assert_eq!(
            node.keep_audit(10, 4096).expect("kept"),
            0,
            "no audit record"
        );
        node.runtime()
            .remove(DEAD_PLACES, &places_key(7))
            .expect("mended");
        node.publish(unmatched(7, 1)).expect("published");
        node.runtime()
            .put(DEAD_PLACES, &places_key(7), b"torn")
            .expect("torn again");
        assert_matches!(node.replay(&replaying(7, 1, 5)), Err(_));
        assert_eq!(
            node.read_journey(XmipJourneyId::new(1001)).expect("read"),
            None
        );
        assert_eq!(node.read_held(5, 0, 10).expect("read").count, 0);
    }

    #[test]
    fn what_a_queue_holds_is_read_oldest_first_and_released_in_any_order() {
        let (node, _) = node();
        for id in 1..=4u128 {
            node.publish(holding(7, id)).expect("published");
        }
        node.publish(holding(8, 9)).expect("another queue");
        let read = node.read_held(7, 0, 10).expect("read");
        let places: Vec<u64> = read.held.iter().map(|held| held.sequence).collect();
        assert_eq!((read.first, read.next, read.count), (0, 4, 4));
        assert_eq!(places, [0, 1, 2, 3]);
        assert_eq!(read.held[2].hold.journey, XmipJourneyId::new(3));

        let delivered = leaving(&node, 7, 2, b"delivered");
        assert!(node.hand_on(delivered.clone()).expect("let go of").0);
        assert!(node.hand_on(delivered.clone()).expect("asked again").0);
        assert_eq!(
            node.read_journey_entry(XmipJourneyId::new(2), 1)
                .expect("read"),
            Some(delivered.result)
        );
        let read = node.read_held(7, 0, 10).expect("read");
        assert_eq!((read.first, read.count), (0, 3), "the first stays");
        assert!(
            node.hand_on(leaving(&node, 7, 1, b"done"))
                .expect("let go of")
                .0
        );
        let read = node.read_held(7, 0, 2).expect("read");
        let places: Vec<u64> = read.held.iter().map(|held| held.sequence).collect();
        assert_eq!((read.first, read.count, places), (2, 2, vec![2, 3]));
        assert_eq!(node.read_held(7, 3, 0).expect("places").held, Vec::new());
        assert_eq!(node.read_held(8, 0, 10).expect("read").count, 1);
    }

    #[test]
    fn an_operation_that_fails_midway_leaves_nothing_of_itself() {
        use super::super::commit::{HELD, PLACES};
        use super::super::queue::{entry_key as held_key, places_key};
        let (node, _) = node();
        // Its writer keeps nothing: it reads what is torn beneath it.
        node.keep_written(0);
        let torn = |queue: u128| {
            node.runtime()
                .put(PLACES, &places_key(queue), b"torn")
                .expect("torn");
        };
        // A Publication whose queue cannot be read, after its Message and
        // Journey were decided.
        torn(7);
        assert_matches!(node.publish(holding(7, 1)), Err(_));
        assert_eq!(
            node.read_message(XmipMessageId::new(1)).expect("read"),
            None
        );
        assert_eq!(
            node.read_journey(XmipJourneyId::new(1)).expect("read"),
            None
        );
        let none_held = node.runtime().get(HELD, &held_key(7, 0)).expect("read");
        assert_eq!(none_held, None);
        assert_eq!(
            node.keep_audit(10, 4096).expect("kept"),
            0,
            "no audit record"
        );

        // A hand-on whose queue cannot be read, after its Journey was
        // written and its place let go of.
        node.publish(holding(8, 2)).expect("published");
        let delivered = leaving(&node, 8, 2, b"delivered");
        torn(8);
        assert_matches!(node.hand_on(delivered), Err(_));
        let left = node.read_journey(XmipJourneyId::new(2)).expect("read");
        assert_eq!(left, Some(journey(XmipJourneyId::new(2), b"held")));
        let entered = node.read_journey_entry(XmipJourneyId::new(2), 1);
        assert_eq!(entered.expect("read"), None, "no entry of it");
        let still = node.runtime().get(HELD, &held_key(8, 0)).expect("read");
        assert_matches!(still, Some(_), "its place kept");
        let taken = node.claim(XmipJourneyId::new(2), &holder(1), 9, LEASE);
        assert_eq!(taken.expect("claimed"), None, "and its claim");
    }

    #[test]
    fn a_stream_heads_its_sequence_until_the_last_journey_born_from_it_closes() {
        let (node, _) = node();
        let sequence = 70;
        let open = |id: u128, origin: u128| {
            let mut record = journey(XmipJourneyId::new(id), b"open");
            record.facts.origin = Some(origin);
            record
        };
        for (origin, journeys) in [(100, vec![1, 2]), (200, vec![3])] {
            let mut published = holding(7, journeys[0]);
            published.message.message = XmipMessageId::new(origin);
            published.journeys = journeys.iter().map(|id| open(*id, origin)).collect();
            published.held = journeys
                .iter()
                .map(|id| super::super::Hold {
                    queue: 7,
                    journey: XmipJourneyId::new(*id),
                    body: Vec::new(),
                })
                .chain([super::super::Hold {
                    queue: sequence,
                    journey: XmipJourneyId::new(origin),
                    body: b"OrdersIn".to_vec(),
                }])
                .collect();
            node.publish(published).expect("published");
        }
        let head = |node: &Node| {
            node.read_held(sequence, 0, 1)
                .expect("read")
                .held
                .first()
                .map(|held| held.hold.journey.value())
        };
        assert_eq!(head(&node), Some(100));
        let closing = |id: u128| leaving(&node, 7, id, b"sent");
        assert!(node.hand_on(closing(1)).expect("handed on").0);
        assert_eq!(head(&node), Some(100), "one of its Journeys is still open");
        assert!(node.hand_on(closing(2)).expect("handed on").0);
        assert_eq!(head(&node), Some(200), "the next Stream heads it now");
        assert!(node.hand_on(closing(3)).expect("handed on").0);
        assert_eq!(head(&node), None);
    }

    #[test]
    fn a_group_delivery_holds_its_place_until_every_member_closes_its_late_places_too() {
        let (node, _) = node();
        let (sequence, late) = (71, 72);
        let member = |id: u128, delivery: u128| {
            let mut record = journey(XmipJourneyId::new(id), b"member");
            record.facts.group_delivery = Some(delivery);
            record
        };
        let place = |queue: u128, holder: u128| super::super::Hold {
            queue,
            journey: XmipJourneyId::new(holder),
            body: b"Everyone".to_vec(),
        };
        // Two deliveries of two members each, the first's place taken as
        // it is published.
        for (delivery, members, message) in [(300, [1, 2], 400), (301, [3, 4], 401)] {
            let mut published = holding(7, members[0]);
            published.message.message = XmipMessageId::new(message);
            published.journeys = members.iter().map(|id| member(*id, delivery)).collect();
            published.held = members
                .iter()
                .map(|id| place(7, *id))
                .chain([place(sequence, delivery)])
                .collect();
            node.publish(published).expect("published");
        }
        let head = |queue: u128| {
            node.read_held(queue, 0, 1)
                .expect("read")
                .held
                .first()
                .map(|held| held.hold.journey.value())
        };
        assert_eq!(head(sequence), Some(300));
        // A member takes a place late, in another of the Group's sequences:
        // kept with its delivery and let go with the rest.
        let mut placing = leaving(&node, 7, 1, b"placed");
        placing.leaves.clear();
        placing.result.facts.group_open = true;
        placing.queued = vec![place(late, 300)];
        assert!(node.hand_on(placing).expect("handed on").0);
        assert_eq!(head(late), Some(300));
        let closing = |id: u128| leaving(&node, 7, id, b"sent");
        assert!(node.hand_on(closing(1)).expect("handed on").0);
        assert_eq!(head(sequence), Some(300), "one member is still open");
        assert!(node.hand_on(closing(2)).expect("handed on").0);
        assert_eq!(head(sequence), Some(301), "the set is complete");
        assert_eq!(head(late), None, "its late place let go with it");
    }

    #[test]
    fn a_turn_writes_its_instance_and_correlation_only_over_the_turn_it_read() {
        use super::super::{InstanceKey, InstanceRecord, InstanceWrite, Turn};
        let (node, _) = node();
        node.publish(holding(7, 1)).expect("published");
        node.publish(holding(7, 2)).expect("published");
        let instance = |turns: u64| InstanceRecord {
            instance: 40,
            work_process: "OrderApproval".into(),
            turns,
            ended: false,
            body: vec![u8::try_from(turns).unwrap_or(u8::MAX)],
            updated_unix_nanos: 0,
        };
        let turn = |hand_on: HandOn, turns: u64| Turn {
            audit: Vec::new(),
            hand_on,
            instances: vec![InstanceWrite {
                record: instance(turns),
                over: turns - 1,
                life: None,
            }],
            keys: vec![InstanceKey {
                key: 50,
                instance: 40,
            }],
            unkeyed: Vec::new(),
        };
        assert!(
            node.turn(&turn(leaving(&node, 7, 1, b"started"), 1))
                .expect("turned")
        );
        assert_eq!(node.read_instance(40).expect("read"), Some(instance(1)));
        assert_eq!(
            node.read_instance_for(&[999, 50], 77).expect("selected"),
            (40, Some(instance(1)))
        );
        assert_eq!(
            node.read_instance_for(&[999], 40).expect("fallback"),
            (40, Some(instance(1)))
        );
        assert_eq!(
            node.read_instance_for(&[], 77).expect("not found"),
            (77, None)
        );
        assert_eq!(node.read_instance_key(50).expect("read"), Some(40));
        let of = |work_process: &str| {
            let query = Query {
                ask: super::super::Ask::InstancesOf {
                    work_process: work_process.to_string(),
                },
                most: 10,
                newest_first: true,
            };
            node.query(&query).expect("searched")
        };
        assert_eq!(of("OrderApproval"), [40], "found by its Work Process");
        assert_eq!(of("Shipping"), [] as [u128; 0]);
        let stale = turn(leaving(&node, 7, 2, b"stale"), 1);
        assert!(
            !node.turn(&stale).expect("decided"),
            "a turn over a turn taken since"
        );
        for inline in [None, Some(Vec::new())] {
            assert!(
                !node
                    .commit_turn(Box::new(stale.clone()), inline)
                    .expect("stale owned turn")
            );
        }
        assert_eq!(node.read_instance(40).expect("read"), Some(instance(1)));
        let read = node.read_journey(XmipJourneyId::new(2)).expect("read");
        assert_eq!(
            read,
            Some(journey(XmipJourneyId::new(2), b"held")),
            "and nothing of it"
        );
        let mut ended = turn(stale.hand_on, 2);
        ended.unkeyed = std::mem::take(&mut ended.keys);
        assert!(node.turn(&ended).expect("turned"));
        assert_eq!(node.read_instance_key(50).expect("read"), None);
    }

    #[test]
    fn two_first_arrivals_of_one_key_start_one_instance_and_only_its_owner_lets_it_go() {
        use super::super::{InstanceKey, InstanceRecord, InstanceWrite, Turn};
        let (node, _) = node();
        for id in [1, 2] {
            node.publish(holding(7, id)).expect("published");
        }
        // Both arrivals read the key unmapped, before either is written,
        // and each starts an Instance by its own Journey.
        let first = |hand_on: HandOn, instance: u128| Turn {
            audit: Vec::new(),
            hand_on,
            instances: vec![InstanceWrite {
                record: InstanceRecord {
                    instance,
                    work_process: "OrderApproval".into(),
                    turns: 1,
                    ended: false,
                    body: Vec::new(),
                    updated_unix_nanos: 0,
                },
                over: 0,
                life: None,
            }],
            keys: vec![InstanceKey { key: 50, instance }],
            unkeyed: Vec::new(),
        };
        let one = first(leaving(&node, 7, 1, b"one"), 41);
        let two = first(leaving(&node, 7, 2, b"two"), 42);
        assert!(node.turn(&one).expect("turned"));
        assert!(
            !node.turn(&two).expect("decided"),
            "the key is the first Instance's"
        );
        assert_eq!(node.read_instance_key(50).expect("read"), Some(41));
        assert_eq!(node.read_instance(42).expect("read"), None, "never started");

        // An Instance letting go of a key another holds leaves it.
        let mut stray = first(two.hand_on, 42);
        stray.keys.clear();
        stray.unkeyed = vec![InstanceKey {
            key: 50,
            instance: 42,
        }];
        assert!(node.turn(&stray).expect("turned"));
        assert_eq!(node.read_instance_key(50).expect("read"), Some(41));
    }

    /// The next entry of the Xmip Journey `id`, saying `body`.
    fn next_entry(node: &Node, id: XmipJourneyId, body: &[u8]) -> XmipJourneyEntryRecord {
        let kept = node.read_journey_standing(id).expect("read");
        let last = kept
            .and_then(|kept| kept.last)
            .map_or(0, |last| last.number);
        entry(id, last + 1, body)
    }

    /// The Message of the Journey `id` claimed and handed on as `body`,
    /// leaving `queue`.
    fn leaving(node: &Node, queue: u128, id: u128, body: &[u8]) -> HandOn {
        let claim = node
            .claim(XmipJourneyId::new(id), &holder(0), id, LEASE)
            .expect("claimed")
            .expect("taken");
        HandOn {
            claim,
            result: next_entry(node, XmipJourneyId::new(id), body),
            messages: Vec::new(),
            next: Vec::new(),
            leaves: vec![queue],
            queued: Vec::new(),
            requeued: Vec::new(),
            failed: None,
            cleared: Vec::new(),
            waits: None,
            kept_for_nanos: None,
            audit: None,
            hop: None,
        }
    }

    #[test]
    fn a_hand_on_that_waits_keeps_its_claim_until_its_due_time_and_moves_a_message_on() {
        let (node, clock) = node();
        node.publish(holding(7, 1)).expect("published");
        let mut moved = leaving(&node, 7, 1, b"moved on");
        moved.queued = vec![super::super::Hold {
            queue: 9,
            journey: XmipJourneyId::new(1),
            body: b"facts".to_vec(),
        }];
        moved.kept_for_nanos = Some(5_000_000_000);
        assert!(node.hand_on(moved).expect("handed on").0);
        assert_eq!(node.read_held(7, 0, 10).expect("read").count, 0, "left");
        let waiting = node.read_held(9, 0, 10).expect("read");
        assert_eq!(
            waiting.held[0].hold.journey,
            XmipJourneyId::new(1),
            "joined"
        );
        let other = node.claim(XmipJourneyId::new(1), &holder(1), 2, LEASE);
        assert_eq!(other.expect("claimed"), None, "kept until it is due");
        clock.pass(Duration::from_nanos(5_000_000_001));
        let lapsed = node.claim(XmipJourneyId::new(1), &holder(1), 2, LEASE);
        assert_matches!(lapsed, Ok(Some(_)), "due: another takes it");
    }

    #[test]
    fn a_publication_claims_what_its_node_carries_on_and_not_what_another_holds() {
        let (node, clock) = node();
        let other = node
            .claim(XmipJourneyId::new(2), &holder(1), 7, LEASE)
            .expect("claimed")
            .expect("taken");
        let claim = |id: u128| Claim {
            journey: XmipJourneyId::new(id),
            holder: holder(0),
            token: id,
            until_unix_nanos: 0,
            fence: 0,
        };
        let publication = Publication {
            claims: vec![claim(1), claim(2)],
            lease_nanos: 1_000,
            hop: None,
            ..holding(7, 1)
        };
        node.publish(publication).expect("published");
        assert_eq!(
            node.claim(XmipJourneyId::new(1), &holder(1), 8, LEASE)
                .expect("c"),
            None
        );
        assert_eq!(
            node.renew(&[other], LEASE)
                .expect("renewed")
                .iter()
                .map(|c| c.token)
                .collect::<Vec<_>>(),
            [7]
        );
        clock.pass(Duration::from_nanos(1_001));
        let lapsed = node.claim(XmipJourneyId::new(1), &holder(1), 8, LEASE);
        assert_matches!(lapsed, Ok(Some(_)), "its lease ran out");
    }

    #[test]
    fn a_publication_asked_again_holds_its_message_once() {
        let (node, _) = node();
        node.publish(holding(7, 1)).expect("published");
        node.publish(holding(7, 1))
            .expect("asked again after a lost answer");
        node.publish(holding(7, 2)).expect("the next");
        let read = node.read_held(7, 0, 10).expect("read");
        let held: Vec<XmipJourneyId> = read.held.iter().map(|held| held.hold.journey).collect();
        assert_eq!((read.next, read.count), (2, 2));
        assert_eq!(held, [XmipJourneyId::new(1), XmipJourneyId::new(2)]);
    }

    /// The Publication holding the Message of the Journey `id` in `queue`,
    /// claimed by the first node under `token` for a microsecond.
    fn claiming(queue: u128, id: u128, token: u128) -> Publication {
        Publication {
            claims: vec![Claim {
                journey: XmipJourneyId::new(id),
                holder: holder(0),
                token,
                until_unix_nanos: 0,
                fence: 0,
            }],
            lease_nanos: 1_000,
            hop: None,
            ..holding(queue, id)
        }
    }

    #[test]
    fn a_publication_asked_again_after_its_journey_was_completed_writes_nothing() {
        let (node, clock) = node();
        let publication = claiming(7, 1, 11);
        let first = node.publish(publication.clone()).expect("published").0;
        assert_eq!(first.len(), 1, "its node holds what it claimed");
        // Its answer lost, its claim lapses; another node sends the Message
        // and takes it out of its queue.
        clock.pass(Duration::from_nanos(1_001));
        assert!(
            node.hand_on(leaving(&node, 7, 1, b"completed"))
                .expect("sent")
                .0
        );

        let again = node.publish(publication).expect("asked again").0;

        assert_eq!(again, Vec::new(), "no claim taken again");
        let read = node.read_journey_standing(XmipJourneyId::new(1));
        let last = read.expect("read").and_then(|kept| kept.last);
        assert_eq!(last.map(|entry| entry.body), Some(b"completed".to_vec()));
        assert_eq!(
            node.read_held(7, 0, 10).expect("read").count,
            0,
            "not queued"
        );
        assert_eq!(node.renew(&first, LEASE).expect("asked"), []);
        assert_eq!(node.keep_audit(10, 4096).expect("kept"), 1, "audited once");
    }

    #[test]
    fn a_publication_is_answered_readable_and_told_durable_once_synced() {
        let (node, _) = node();
        let (held, durable) = node.publish(claiming(7, 1, 11)).expect("published");
        assert_eq!(held.len(), 1, "its claim decided");
        // Readable as answered, whether or not the sync is over.
        assert_matches!(node.read_journey(XmipJourneyId::new(1)), Ok(Some(_)));
        durable.wait().expect("durable");
        assert_eq!(durable.told(), Some(true));
    }

    #[test]
    fn a_publication_asked_again_while_its_claims_hold_answers_them_as_they_are() {
        let (node, _) = node();
        let publication = Publication {
            lease_nanos: u64::try_from(LEASE.as_nanos()).expect("a lease"),
            hop: None,
            ..claiming(7, 1, 11)
        };
        let first = node.publish(publication.clone()).expect("published").0;
        let again = node.publish(publication).expect("asked again").0;
        assert_eq!(again, first, "the outcome it had");
        assert_eq!(node.read_held(7, 0, 10).expect("read").count, 1);
    }

    #[test]
    fn another_publication_of_a_message_published_before_is_refused_and_writes_nothing() {
        let (node, _) = node();
        node.publish(holding(7, 1)).expect("published");
        let mut other = holding(7, 1);
        other.message.body = b"another order".to_vec();
        other.held[0].queue = 8;
        let refused = node.publish(other);
        assert_matches!(
            &refused,
            Err(PersistError::Failed { reason }) if reason.contains("before"),
            "{refused:?}"
        );
        let message = node.read_message(XmipMessageId::new(1)).expect("read");
        assert_eq!(message.map(|m| m.body), Some(b"order".to_vec()));
        assert_eq!(node.read_held(8, 0, 10).expect("read").count, 0);
        node.publish(holding(7, 2))
            .expect("another Message is published");
    }

    #[test]
    fn a_hand_on_after_a_mere_release_is_not_success() {
        let (node, _) = node();
        let claim = node
            .claim(JOURNEY_ID, &holder(0), 1, LEASE)
            .expect("claimed")
            .expect("taken");
        assert!(node.release(&claim).expect("released"));
        let hand_on = HandOn {
            claim,
            result: entry(JOURNEY_ID, 1, b"routed"),
            messages: Vec::new(),
            next: Vec::new(),
            leaves: Vec::new(),
            queued: Vec::new(),
            requeued: Vec::new(),
            failed: None,
            cleared: Vec::new(),
            waits: None,
            kept_for_nanos: None,
            audit: None,
            hop: None,
        };
        assert!(!node.hand_on(hand_on).expect("hand-on").0, "only released");
        assert_eq!(node.read_journey(JOURNEY_ID).expect("read"), None);
    }

    #[test]
    fn the_audit_keeper_moves_each_record_once_oldest_first() {
        let (node, _) = node();
        let entries: Vec<AuditEntry> = (1..=5u128)
            .map(|id| AuditEntry {
                id: AuditId::new(id),
                body: format!("record {id}").into_bytes(),
                audited: None,
                facts: AuditFacts::default(),
            })
            .collect();
        for entry in &entries {
            node.write_audit(entry).expect("written");
        }
        // The same record written twice, as a request asked again after a
        // lost answer writes it.
        node.write_audit(&entries[0]).expect("written again");
        // A move cut short: kept there already, not yet forgotten here.
        let second = KeptAudit {
            id: entries[1].id,
            streams: Vec::new(),
            facts: AuditFacts::default(),
        };
        node.audit()
            .put_new(
                KEPT_AUDIT,
                &second.id.value().to_be_bytes(),
                &second.bytes(),
            )
            .expect("kept before");
        assert_eq!(node.keep_audit(2, 4096).expect("kept"), 2);
        assert_eq!(node.keep_audit(100, 4096).expect("kept"), 4);
        assert_eq!(node.keep_audit(100, 4096).expect("kept"), 0);
        for entry in entries.iter().filter(|entry| entry.id != second.id) {
            let kept = crate::fixture::kept_as_written(&node, entry.id);
            assert_eq!(kept, Some(entry.clone()));
        }
        let before = node.read_kept_audit(second.id).expect("read");
        assert_eq!(before, Some(second), "not kept again");
        assert_eq!(sequence(node.runtime(), KEPT).expect("kept"), 6);
        for number in 0..6u64 {
            let left = node
                .runtime()
                .get(AUDIT, &number.to_be_bytes())
                .expect("read");
            assert_eq!(left, None, "record {number} left the runtime database");
        }
        for entry in &entries {
            let id = entry.id.value().to_be_bytes();
            assert_matches!(node.audit().get(KEPT_AUDIT, &id), Ok(Some(_)));
            let elsewhere = node.administration().get(KEPT_AUDIT, &id).expect("read");
            assert_eq!(elsewhere, None, "nothing audit in administration");
        }
    }
}
