//! Admission, recovery and expiry share the durable writer.
use super::*;
use crate::storage::ReceiptPolicy;
use xcore::clock::Stepped;

fn ask(source: u8, id: u128) -> Op {
    let mut publication = crate::fixture::crowd::publication(1..2);
    publication.message.message = xcore::MessageId::new(id);
    Op::PublishSource(
        Some([source; 32]),
        [1; 32],
        None,
        Box::new(publication.into()),
    )
}

#[test]
fn full_survives_restart_without_expiry_and_still_recognizes_replays() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let clock = Arc::new(Stepped::at(1_000));
    let open = || {
        let (writer, _) = writer_at(&memory, &hooks, &keys, Arc::clone(&clock) as Arc<dyn Clock>);
        writer
            .receipts
            .set(ReceiptPolicy {
                limit: 1,
                window: None,
            })
            .expect("policy");
        writer
    };
    let first = open();
    assert!(matches!(first.submit(ask(1, 1)), Ok(Done::Claims(_))));
    drop(first);
    clock.pass(Duration::from_hours(8760));
    let again = open();
    again.submit(Op::Maintenance).expect("maintenance");
    assert!(
        again
            .submit(ask(2, 2))
            .is_err_and(|e| e.to_string().contains("receipt limit"))
    );
    assert!(matches!(again.submit(ask(1, 3)), Ok(Done::Written)));
    assert!(again.submit(ask(2, 4)).is_err());
}

#[test]
fn only_an_explicit_window_recycles_a_slot_at_its_boundary() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let clock = Arc::new(Stepped::at(1_000));
    let open = || {
        let (writer, _) = writer_at(&memory, &hooks, &keys, Arc::clone(&clock) as Arc<dyn Clock>);
        writer
            .receipts
            .set(ReceiptPolicy {
                limit: 1,
                window: Some(Duration::from_secs(60)),
            })
            .expect("policy");
        writer
    };
    let first = open();
    first.submit(ask(1, 1)).expect("first");
    drop(first);
    let again = open();
    clock.pass(Duration::from_secs(59));
    assert!(again.submit(ask(2, 2)).is_err());
    assert!(matches!(again.submit(ask(1, 3)), Ok(Done::Written)));
    clock.pass(Duration::from_secs(1));
    assert!(matches!(again.submit(ask(2, 4)), Ok(Done::Claims(_))));
    assert!(again.submit(ask(1, 5)).is_err());
    assert!(matches!(again.submit(ask(2, 6)), Ok(Done::Written)));
}

#[test]
fn an_incomplete_seal_consumes_no_slot_and_racing_sources_share_the_limit() {
    let (writer, _) = writer(&Arc::default(), &Arc::default(), &keys());
    writer
        .receipts
        .set(ReceiptPolicy {
            limit: 1,
            window: None,
        })
        .expect("policy");
    let incomplete = crate::storage::SourceWrite::Seal(xcore::MessageId::new(1), 2);
    assert!(
        writer
            .submit(Op::PublishSource(
                Some([0; 32]),
                [1; 32],
                None,
                Box::new(incomplete)
            ))
            .is_err()
    );
    let ready = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        let contenders: Vec<_> = (1_u8..=8)
            .map(|id| {
                let ready = &ready;
                let writer = &writer;
                scope.spawn(move || {
                    ready.wait();
                    match writer.submit(ask(id, u128::from(id))) {
                        Ok(Done::Claims(_)) => Some(id),
                        Err(why) if why.to_string().contains("receipt limit") => None,
                        _ => panic!("unexpected admission result"),
                    }
                })
            })
            .collect();
        let admitted: Vec<_> = contenders
            .into_iter()
            .filter_map(|task| task.join().expect("receiver"))
            .collect();
        assert_eq!(admitted.len(), 1);
        assert!(matches!(
            writer.submit(ask(admitted[0], 10)),
            Ok(Done::Written)
        ));
    });
}

#[test]
fn legacy_private_children_reenter_cleanup_only_with_matching_evidence() {
    use super::super::{CHUNK, PUBLICATION, STREAM, debatch};
    use crate::storage::{ReceiveInput, StreamChunk, StreamDigest, StreamRecord};
    use codec::form::Form;
    use xcore::{MessageId, StreamId};
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let clock = Arc::new(Stepped::at(1_000));
    let (writer, store) = writer_at(&memory, &hooks, &keys, Arc::clone(&clock) as Arc<dyn Clock>);
    let parent = MessageId::new(73);
    for id in 1..=4 {
        let stream = StreamId::new(id);
        let chunk = StreamChunk {
            stream,
            index: 0,
            bytes: vec![7],
        };
        let mut digest = StreamDigest::default();
        digest.update(&chunk.bytes);
        let record = StreamRecord {
            stream,
            length: 1,
            chunks: 1,
            digest: digest.finish(),
            written_unix_nanos: 1,
        };
        store
            .put(STREAM, &id.to_be_bytes(), &record.bytes())
            .expect("legacy record");
        let at = crate::storage::stream::chunk_key(stream, 0);
        store.put(CHUNK, &at, &chunk.bytes()).expect("legacy chunk");
        if id != 3 {
            let hash = if id == 4 { [0; 32] } else { record.digest };
            store
                .put(PUBLICATION, &debatch::private(parent, id), &hash)
                .expect("old marker");
        }
        let recover = || writer.submit(Op::ReceiveInput(ReceiveInput::Reindex(parent, stream)));
        match id {
            1 => {
                writer
                    .submit(Op::StageRecord(parent, chunk))
                    .expect("retry");
            }
            4 => assert!(recover().is_err()),
            _ => {
                recover().expect("recover");
                recover().expect("idempotent");
            }
        }
    }
    drop(writer);
    drop(store);
    clock.pass(Duration::from_secs(301));
    let (again, store) = writer_at(&memory, &hooks, &keys, clock);
    again.submit(Op::Maintenance).expect("sweep after restart");
    for id in 1_u128..=4 {
        let at = crate::storage::stream::chunk_key(StreamId::new(id), 0);
        assert_eq!(
            store
                .get(STREAM, &id.to_be_bytes())
                .expect("record")
                .is_some(),
            id > 2
        );
        assert_eq!(store.get(CHUNK, &at).expect("chunk").is_some(), id > 2);
    }
}
