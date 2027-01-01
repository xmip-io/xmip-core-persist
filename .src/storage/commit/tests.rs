//! The writer attacked where the disk is: a sync held while a request is
//! asked again, a sync that fails, and a batch that panics once written.

mod handed;
mod receipts;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::time::Duration;

use secret::{Held, KekName};
use xcore::{Clock, SystemClock, XmipJourneyId};

use super::{Committer, Done, Op};
use crate::fixture::{Hooked, Hooks, Memory};
use crate::storage::columns::Columns;
use crate::storage::record::Claim;
use crate::storage::schema::Database;
use crate::{EncryptedStore, PersistError};

type Store = EncryptedStore<Hooked<Arc<Memory>>>;
type Keys = Held<secret::fixture::Memory>;

/// A writer over a store in `memory` its `hooks` steer, sealed under `keys`.
fn writer(memory: &Arc<Memory>, hooks: &Arc<Hooks>, keys: &Keys) -> (Committer, Arc<Store>) {
    writer_at(memory, hooks, keys, Arc::new(SystemClock))
}

fn writer_at(
    memory: &Arc<Memory>,
    hooks: &Arc<Hooks>,
    keys: &Keys,
    clock: Arc<dyn Clock>,
) -> (Committer, Arc<Store>) {
    let kek = KekName::new("storage").expect("a name");
    let engine = Hooked::new(Arc::clone(memory), hooks);
    let store = Arc::new(EncryptedStore::open(engine, keys, &kek).expect("opened"));
    let columns = Arc::new(Columns::of(Database::Runtime));
    let epoch = Arc::new(AtomicU64::new(1));
    let watch = Arc::default();
    let kept = Arc::new(AtomicUsize::new(crate::storage::WRITER_KEPT));
    let committer = Committer::start(Arc::clone(&store), (clock, columns, epoch, watch), kept)
        .expect("the writer");
    (committer, store)
}

/// The receipt of `source`, kept for a day.
fn receipt(source: [u8; 32]) -> crate::storage::Receipt {
    let kept = Duration::from_hours(24);
    crate::storage::Receipt { source, kept }
}

#[test]
fn a_new_writer_reclaims_a_private_stream_after_its_worker_disappears() {
    use crate::storage::XmipStreamChunk;
    use xcore::{XmipMessageId, XmipStreamId, clock::Stepped};
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let clock = Arc::new(Stepped::at(1_000));
    let parent = XmipMessageId::new(77);
    let stream = XmipStreamId::new(123);
    let key = stream.value().to_be_bytes();
    {
        let (before, _) = writer_at(&memory, &hooks, &keys, Arc::clone(&clock) as Arc<dyn Clock>);
        before
            .submit(Op::StageRecord(
                parent,
                XmipStreamChunk {
                    stream,
                    index: 0,
                    bytes: vec![42].into(),
                },
            ))
            .expect("durable child");
    }
    clock.pass(Duration::from_secs(301));
    let (after, store) = writer_at(&memory, &hooks, &keys, clock);
    assert!(store.get(super::STREAM, &key).expect("reopen").is_some());
    after.submit(Op::Maintenance).expect("maintenance");
    assert!(store.get(super::STREAM, &key).expect("expired").is_none());
    assert!(
        store
            .get(super::CHUNK, &crate::storage::stream::chunk_key(stream, 0))
            .expect("child")
            .is_none()
    );
    assert!(after.submit(Op::RenewRecords(parent)).is_err());
}

fn claim(number: u128, token: u128) -> Op {
    Op::Claim {
        claim: Claim {
            journey: XmipJourneyId::new(0x0199_0000_0000_7000_8000_0000_0000_0000 + number),
            holder: configure::fixture::test_cluster().node_scope(0),
            token,
            until_unix_nanos: 0,
            fence: 0,
        },
        lease_nanos: 30_000_000_000,
    }
}

fn keys() -> Keys {
    Held::new(secret::fixture::Memory::default())
}

#[test]
fn a_request_asked_again_while_its_sync_is_held_is_not_answered_durable_before_it() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let (committer, _) = writer(&memory, &hooks, &keys);
    hooks.hold_syncs();
    let (taken, first) = committer.ahead(claim(1, 7)).expect("decided");
    assert!(
        matches!(taken, Done::Claim(crate::storage::Reservation::Granted(_))),
        "taken"
    );
    assert!(hooks.wait_held(Duration::from_secs(10)), "its sync is held");
    // Asked again under its token: found written, nothing of its own.
    let (again, repeated) = committer.ahead(claim(1, 7)).expect("decided");
    assert!(
        matches!(again, Done::Claim(crate::storage::Reservation::Granted(_))),
        "held, as asked"
    );
    assert_eq!(first.told(), None, "the first is not durable yet");
    assert_eq!(repeated.told(), None, "nor is what found it written");
    hooks.release_syncs();
    first.wait().expect("durable");
    repeated.wait().expect("durable with it");
}

#[test]
fn a_publication_asked_again_says_what_its_own_batch_worked_and_is_durable_with_the_first() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let (committer, _) = writer(&memory, &hooks, &keys);
    let many = || Op::Publish(Box::new(crate::fixture::crowd::publication(1..257)));
    hooks.hold_syncs();
    let (_, first) = committer.ahead(many()).expect("published");
    assert!(hooks.wait_held(Duration::from_secs(10)), "its sync is held");
    // Asked again: found written, nothing of its own to write or sync.
    let (_, again) = committer.ahead(many()).expect("found written");
    assert!(again.worked() > Duration::ZERO, "its own batch's work");
    assert!(
        again.worked() < first.worked(),
        "never the first batch's: {:?} for 256 Journeys written, {:?} found",
        first.worked(),
        again.worked()
    );
    assert_eq!(again.told(), None, "durable with the first, not before it");
    hooks.release_syncs();
    again.wait().expect("durable with it");
    assert_eq!(again.synced(), Duration::ZERO, "it synced nothing");
}

#[test]
fn racing_receivers_publish_a_record_only_once() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let (committer, _) = writer(&memory, &hooks, &keys);
    let ready = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        let contenders: Vec<_> = (1..=8)
            .map(|id| {
                let ready = &ready;
                let committer = &committer;
                scope.spawn(move || {
                    let mut publication = crate::fixture::crowd::publication(1..2);
                    publication.message.message = xcore::XmipMessageId::new(id);
                    let op = Op::PublishSource(
                        Some(receipt([9; 32])),
                        [1; 32],
                        None,
                        Box::new(publication.into()),
                    );
                    ready.wait();
                    match committer.submit(op).expect("accepted") {
                        Done::Claims(_) => 1,
                        Done::Written => 0,
                        _ => panic!("unexpected Receive decision"),
                    }
                })
            })
            .collect();
        let winners: u32 = contenders
            .into_iter()
            .map(|t| t.join().expect("receiver"))
            .sum();
        assert_eq!(winners, 1);
    });
}

#[test]
fn source_receipts_survive_reopen_and_distinguish_retries_from_conflicts() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let ask = |id, hash| {
        let mut publication = crate::fixture::crowd::publication(1..2);
        publication.message.message = xcore::XmipMessageId::new(id);
        Op::PublishSource(
            Some(receipt([9; 32])),
            [hash; 32],
            None,
            Box::new(publication.into()),
        )
    };
    {
        let (committer, _) = writer(&memory, &hooks, &keys);
        assert!(matches!(committer.submit(ask(1, 1)), Ok(Done::Claims(_))));
        assert!(matches!(committer.submit(ask(1, 1)), Ok(Done::Claims(_))));
    }
    let (committer, _) = writer(&memory, &hooks, &keys);
    assert!(matches!(committer.submit(ask(2, 1)), Ok(Done::Written)));
    assert!(committer.submit(ask(3, 2)).is_err());
    assert!(matches!(committer.submit(ask(4, 1)), Ok(Done::Written)));
}

#[test]
fn a_sync_that_fails_stops_every_read_and_write_until_reopened_from_its_log() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let (committer, store) = writer(&memory, &hooks, &keys);
    committer.submit(claim(1, 7)).expect("written, durable");
    hooks.fail_syncs(true);
    let failed = committer.submit(claim(2, 7));
    assert!(
        matches!(failed.err(), Some(PersistError::Engine { .. })),
        "the sync's failure"
    );
    hooks.fail_syncs(false);
    let refused = committer.submit(claim(3, 7));
    assert!(
        refused.is_err_and(|why| why.to_string().contains("stopped")),
        "no write after a failed sync"
    );
    assert!(store.get("claim", b"any").is_err(), "no read either");
    drop((committer, store));

    // Opened again over the engine: written and read again.
    let (committer, _) = writer(&memory, &hooks, &keys);
    committer
        .submit(claim(4, 7))
        .expect("written after a reopen");
}

#[test]
fn losing_confirmation_stops_the_writer_until_reopened() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    {
        let (committer, store) = writer(&memory, &hooks, &keys);
        hooks.lose_next_confirmation();
        let lost = committer.submit(claim(1, 7));
        assert!(lost.is_err_and(|why| why.to_string().contains("confirmation lost")));
        assert!(committer.submit(claim(2, 7)).is_err());
        assert!(store.get("claim", b"any").is_err());
    }
    let (committer, _) = writer(&memory, &hooks, &keys);
    assert!(committer.submit(claim(2, 7)).is_ok());
}

#[test]
fn a_batch_that_panics_once_written_stops_the_node_and_tells_it_failed() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let (committer, store) = writer(&memory, &hooks, &keys);
    hooks.panic_after_deferred(true);
    assert!(committer.submit(claim(1, 7)).is_err(), "answered, failed");
    hooks.panic_after_deferred(false);
    let refused = committer.submit(claim(2, 7));
    assert!(
        refused.is_err_and(|why| why.to_string().contains("panicked")),
        "the node stopped, and says why"
    );
    assert!(store.get("claim", b"any").is_err(), "nothing read either");
}

#[test]
fn witness_reopens_count_the_last_durable_term_from_each_new_clock() {
    use crate::storage::Reservation::{Busy, Granted};
    use xcore::clock::Stepped;

    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let clock = Arc::new(Stepped::at(1_000));
    let open = || writer_at(&memory, &hooks, &keys, Arc::clone(&clock) as Arc<dyn Clock>).0;
    let ask = |token| {
        Op::Reserve(
            Claim::asked(XmipJourneyId::new(17), "storage/42", token),
            30,
        )
    };
    let writer = open();
    let Done::Claim(Granted(first)) = writer.submit(ask(1)).expect("grant") else {
        panic!("no grant");
    };
    let renew = |lease_nanos| Op::Renew {
        claims: vec![first.clone()],
        lease_nanos,
    };
    for duration in [90, 15] {
        assert!(matches!(writer.submit(renew(duration)), Ok(Done::Claims(c)) if c.len() == 1));
    }
    drop(writer);

    for wall in [10_000, 1, 200_000] {
        clock.set_wall(wall);
        let reopened = open();
        for token in [1, 2] {
            assert!(matches!(
                reopened.submit(ask(token)),
                Ok(Done::Claim(Busy(left))) if left == Duration::from_nanos(91)
            ));
        }
        assert!(matches!(reopened.submit(renew(900)), Ok(Done::Claims(c)) if c.is_empty()));
        clock.pass(Duration::from_nanos(90));
        assert!(matches!(
            reopened.submit(ask(2)),
            Ok(Done::Claim(Busy(left))) if left == Duration::from_nanos(1)
        ));
        if wall == 200_000 {
            clock.pass(Duration::from_nanos(1));
            assert!(matches!(
                reopened.submit(ask(2)),
                Ok(Done::Claim(Granted(next))) if next.fence > first.fence
            ));
        }
    }
}

#[test]
fn a_legacy_witness_deadline_alone_cannot_establish_safe_expiry() {
    use xcore::clock::Stepped;
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let clock = Arc::new(Stepped::at(1_000));
    let journey = XmipJourneyId::new(17);
    let (writer, _) = writer_at(&memory, &hooks, &keys, Arc::clone(&clock) as Arc<dyn Clock>);
    writer
        .submit(Op::Claim {
            claim: Claim::asked(journey, "storage/42", 1),
            lease_nanos: 30,
        })
        .expect("legacy record");
    drop(writer);
    clock.set_wall(10_000);
    let (again, _) = writer_at(&memory, &hooks, &keys, clock);
    let attempt = Op::Reserve(Claim::asked(journey, "storage/43", 2), 30);
    assert!(again.submit(attempt).is_err());
}
