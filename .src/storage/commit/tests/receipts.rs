//! A receipt's time, recovery and retirement share the durable writer.
use super::*;
use crate::storage::Receipt;
use xcore::clock::Stepped;

/// `source` publishing the Message `id`, its receipt kept for `kept`.
fn ask(source: u8, id: u128, kept: Duration) -> Op {
    let mut publication = crate::fixture::crowd::publication(1..2);
    publication.message.message = xcore::XmipMessageId::new(id);
    let source = [source; 32];
    Op::PublishSource(
        Some(Receipt { source, kept }),
        [1; 32],
        None,
        Box::new(publication.into()),
    )
}

const MINUTE: Duration = Duration::from_mins(1);

#[test]
fn a_receipt_survives_a_restart_and_ends_at_its_time() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let clock = Arc::new(Stepped::at(1_000));
    let open = || writer_at(&memory, &hooks, &keys, Arc::clone(&clock) as Arc<dyn Clock>).0;
    let first = open();
    assert!(matches!(
        first.submit(ask(1, 1, MINUTE)),
        Ok(Done::Claims(_))
    ));
    drop(first);
    clock.pass(MINUTE.saturating_sub(Duration::from_nanos(1)));
    let again = open();
    again.submit(Op::Maintenance).expect("maintenance");
    assert!(
        matches!(again.submit(ask(1, 2, MINUTE)), Ok(Done::Written)),
        "a nanosecond short, and still known"
    );
    clock.pass(Duration::from_nanos(1));
    again.submit(Op::Maintenance).expect("maintenance");
    assert!(
        matches!(again.submit(ask(1, 3, MINUTE)), Ok(Done::Claims(_))),
        "a repeat does not lengthen it"
    );
}

#[test]
fn receipts_kept_for_unlike_times_never_wait_on_each_other() {
    let clock = Arc::new(Stepped::at(1_000));
    let told = Arc::clone(&clock) as Arc<dyn Clock>;
    let (writer, _) = writer_at(&Arc::default(), &Arc::default(), &keys(), told);
    writer.submit(ask(1, 1, MINUTE * 60)).expect("an hour");
    writer.submit(ask(2, 2, MINUTE)).expect("a minute");
    writer
        .submit(ask(3, 5, Duration::MAX))
        .expect("without end");
    clock.pass(MINUTE);
    writer.submit(Op::Maintenance).expect("maintenance");
    assert!(matches!(
        writer.submit(ask(2, 3, MINUTE)),
        Ok(Done::Claims(_))
    ));
    assert!(matches!(
        writer.submit(ask(1, 4, MINUTE * 60)),
        Ok(Done::Written)
    ));
    clock.pass(MINUTE * 60 * 24 * 365);
    writer.submit(Op::Maintenance).expect("maintenance");
    assert!(matches!(
        writer.submit(ask(3, 6, Duration::MAX)),
        Ok(Done::Written)
    ));
}

#[test]
fn each_publication_retires_more_than_it_adds() {
    let clock = Arc::new(Stepped::at(1_000));
    let told = Arc::clone(&clock) as Arc<dyn Clock>;
    let (writer, store) = writer_at(&Arc::default(), &Arc::default(), &keys(), told);
    let kept = |sources: std::ops::RangeInclusive<u8>| {
        sources
            .filter(|source| {
                let key = super::super::retention::receipt_key(&[*source; 32]);
                store
                    .get(super::super::PUBLICATION, &key)
                    .expect("read")
                    .is_some()
            })
            .count()
    };
    for source in 1..=6 {
        writer
            .submit(ask(source, source.into(), MINUTE))
            .expect("published");
    }
    assert_eq!(kept(1..=6), 6);
    clock.pass(MINUTE);
    for (source, left) in [(7, 4), (8, 2), (9, 0)] {
        writer
            .submit(ask(source, source.into(), MINUTE))
            .expect("published");
        assert_eq!(kept(1..=6), left);
    }
    assert_eq!(kept(7..=9), 3);
}

#[test]
fn an_incomplete_seal_leaves_no_receipt() {
    let (writer, _) = writer(&Arc::default(), &Arc::default(), &keys());
    let incomplete = crate::storage::SourceWrite::Seal(xcore::XmipMessageId::new(1), 2);
    let receipt = Receipt {
        source: [1; 32],
        kept: MINUTE,
    };
    let sealed = Op::PublishSource(Some(receipt), [1; 32], None, Box::new(incomplete));
    assert!(writer.submit(sealed).is_err());
    assert!(matches!(
        writer.submit(ask(1, 2, MINUTE)),
        Ok(Done::Claims(_))
    ));
}

#[test]
fn legacy_private_children_reenter_cleanup_only_with_matching_evidence() {
    use super::super::{CHUNK, PUBLICATION, STREAM, debatch};
    use crate::storage::{ReceiveInput, XmipStreamChunk, XmipStreamDigest, XmipStreamRecord};
    use codec::form::Form;
    use xcore::{XmipMessageId, XmipStreamId};
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let clock = Arc::new(Stepped::at(1_000));
    let (writer, store) = writer_at(&memory, &hooks, &keys, Arc::clone(&clock) as Arc<dyn Clock>);
    let parent = XmipMessageId::new(73);
    for id in 1..=4 {
        let stream = XmipStreamId::new(id);
        let chunk = XmipStreamChunk {
            stream,
            index: 0,
            bytes: vec![7].into(),
        };
        let mut digest = XmipStreamDigest::default();
        digest.update(&chunk.bytes);
        let record = XmipStreamRecord {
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
        let at = crate::storage::stream::chunk_key(XmipStreamId::new(id), 0);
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
