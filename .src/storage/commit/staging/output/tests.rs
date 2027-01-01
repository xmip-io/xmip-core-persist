use crate::fixture::crowd::{QUEUE, node, publication};
use crate::storage::{
    Receipt, ReceiveInput, XmipStorage, XmipStreamChunk, XmipStreamDigest, XmipStreamRecord,
};
use std::time::Duration;
use xcore::{XmipMessageId, XmipStreamId};

fn piece(id: u128, index: u32) -> XmipStreamChunk {
    XmipStreamChunk {
        stream: XmipStreamId::new(id),
        index,
        bytes: vec![7].into(),
    }
}

fn end(id: u128) -> XmipStreamRecord {
    let mut digest = XmipStreamDigest::default();
    digest.update(&[7, 7]);
    XmipStreamRecord {
        stream: XmipStreamId::new(id),
        chunks: 2,
        length: 2,
        digest: digest.finish(),
        written_unix_nanos: 0,
    }
}

#[test]
fn an_interrupted_preparation_is_reclaimed_in_pages_without_reviving_a_gap() {
    let (storage, clock) = node();
    for index in 0..70 {
        storage
            .prepare_chunk(piece(1, index), None)
            .expect("append");
    }
    clock.pass(Duration::from_secs(301));
    storage.maintain().expect("first sweep");
    let stream = XmipStreamId::new(1);
    assert!(storage.read_chunk(stream, 5).expect("kept").is_some());
    assert!(storage.read_chunk(stream, 6).expect("reclaimed").is_none());
    assert!(storage.prepare_chunk(piece(1, 6), None).is_err());
    clock.pass(Duration::from_secs(2));
    storage.maintain().expect("resume");
    for index in 0..70 {
        assert!(storage.read_chunk(stream, index).expect("gone").is_none());
    }
    assert!(storage.prepare_chunk(piece(1, 1), Some(end(1))).is_err());
    assert!(
        storage
            .read_stream(stream)
            .expect("no final record")
            .is_none()
    );
}

#[test]
fn progress_renews_a_preparation_and_completion_survives_sweeps_and_retries() {
    let (storage, clock) = node();
    storage.prepare_chunk(piece(1, 0), None).expect("first");
    storage.prepare_chunk(piece(2, 0), None).expect("second");
    clock.pass(Duration::from_secs(200));
    storage.prepare_chunk(piece(2, 1), None).expect("renewed");
    clock.pass(Duration::from_secs(110));
    storage.maintain().expect("only first expired");
    assert!(
        storage
            .read_chunk(XmipStreamId::new(1), 0)
            .expect("gone")
            .is_none()
    );
    assert!(
        storage
            .read_chunk(XmipStreamId::new(2), 0)
            .expect("renewed")
            .is_some()
    );
    for _ in 0..2 {
        storage
            .prepare_chunk(piece(3, 0), None)
            .expect("retry first");
    }
    assert!(storage.prepare_chunk(piece(3, 2), None).is_err());
    assert!(storage.prepare_chunk(piece(3, 1), Some(end(4))).is_err());
    for _ in 0..2 {
        storage
            .prepare_chunk(piece(3, 1), Some(end(3)))
            .expect("retry finish");
    }
    clock.pass(Duration::from_secs(301));
    storage.maintain().expect("sweep");
    let id = XmipStreamId::new(3);
    assert_eq!(
        storage
            .read_stream(id)
            .expect("read")
            .expect("completed")
            .length,
        2
    );
    for index in 0..2 {
        assert!(storage.read_chunk(id, index).expect("complete").is_some());
        assert!(
            storage
                .read_chunk(XmipStreamId::new(2), index)
                .expect("gone")
                .is_none()
        );
    }
}

#[test]
fn a_repeat_is_decided_at_publication_and_cleanup_cannot_touch_the_winner() {
    let (storage, clock) = node();
    for id in 1..=3 {
        for index in 0..2 {
            storage
                .receive_input(ReceiveInput::Append(
                    piece(id, index),
                    (index == 1).then(|| end(id)),
                ))
                .expect("temporary input");
        }
    }
    let publish = |key: u8, id| {
        let mut publication = publication(1..2);
        publication.message.message = XmipMessageId::new(id);
        publication.message.facts.stream = Some(id);
        storage.publish_source(
            Some(Receipt {
                source: [key; 32],
                kept: Duration::from_hours(24),
            }),
            end(id).digest,
            Some(crate::storage::XmipReceiveStreams {
                checkpoint: Some(Box::new(([9; 32], id.to_string()))),
                original: XmipStreamId::new(id),
                converted: None,
                received: None,
            }),
            publication.into(),
        )
    };
    assert!(publish(1, 1).expect("winner").0.is_some());
    let repeat = publish(1, 2).expect("the same record");
    assert!(repeat.0.is_none(), "published once");
    assert_eq!(
        storage.read_checkpoint([9; 32]).expect("checkpoint"),
        Some(b"1".to_vec())
    );
    for id in 1..=2 {
        assert!(
            !storage
                .receive_input(ReceiveInput::Discard(XmipStreamId::new(id)))
                .expect("discard")
        );
    }
    assert!(
        storage
            .read_stream(XmipStreamId::new(2))
            .expect("loser")
            .is_none()
    );
    clock.pass(Duration::from_secs(301));
    storage
        .maintain()
        .expect("recover abandoned complete input");
    for id in 1..=3 {
        let stream = XmipStreamId::new(id);
        assert_eq!(
            storage.read_stream(stream).expect("record").is_some(),
            id == 1
        );
        for index in 0..2 {
            assert_eq!(
                storage.read_chunk(stream, index).expect("chunk").is_some(),
                id == 1
            );
        }
    }
}

/// A receive step publishes the Message a claim names under an ID of its
/// own. Until 2026-12-25 the claimed one read as never published, and its
/// file was given back and published again.
#[test]
fn a_claimed_message_published_under_another_id_is_found_and_published_once() {
    let (storage, _) = node();
    let claimed = XmipMessageId::new(900);
    let publish = |id: u128| {
        for index in 0..2 {
            let end = (index == 1).then(|| end(id));
            storage
                .receive_input(ReceiveInput::Append(piece(id, index), end))
                .expect("input");
        }
        let mut made = publication(id..id + 1);
        made.message.facts.stream = Some(id);
        let input = crate::storage::XmipReceiveStreams {
            checkpoint: None,
            original: XmipStreamId::new(id),
            converted: None,
            received: Some(claimed),
        };
        storage.publish_source(None, end(id).digest, Some(input), made.into())
    };
    assert!(!storage.has_publication(claimed).expect("before"));
    publish(1).expect("published");
    assert!(storage.has_publication(claimed).expect("claimed"));
    assert!(
        storage
            .has_publication(XmipMessageId::new(1))
            .expect("made")
    );
    assert!(
        !storage
            .has_publication(XmipMessageId::new(901))
            .expect("other")
    );
    publish(2).expect("known already");
    assert!(
        !storage
            .has_publication(XmipMessageId::new(2))
            .expect("retry")
    );
    assert_eq!(storage.read_held(QUEUE, 0, 10).expect("held").count, 1);
}

#[test]
fn interrupted_discard_leaves_a_bounded_cursor_for_maintenance() {
    let (storage, clock) = node();
    let stream = XmipStreamId::new(8);
    for index in 0..70 {
        storage
            .receive_input(ReceiveInput::Append(piece(8, index), None))
            .expect("append");
    }
    assert!(
        storage
            .receive_input(ReceiveInput::Discard(stream))
            .expect("first page")
    );
    assert!(storage.read_chunk(stream, 5).expect("pending").is_some());
    assert!(storage.read_chunk(stream, 6).expect("gone").is_none());
    clock.pass(Duration::from_secs(301));
    storage.maintain().expect("finish discard");
    for index in 0..70 {
        assert!(storage.read_chunk(stream, index).expect("gone").is_none());
    }
}

#[test]
fn processing_progress_keeps_both_private_streams_until_the_worker_stops() {
    let (storage, clock) = node();
    for id in 1..=2 {
        for index in 0..2 {
            storage
                .receive_input(ReceiveInput::Append(
                    piece(id, index),
                    (index == 1).then(|| end(id)),
                ))
                .expect("stage");
        }
    }
    let raw = XmipStreamId::new(1);
    let converted = XmipStreamId::new(2);
    clock.pass(Duration::from_secs(240));
    storage
        .receive_input(ReceiveInput::Renew(raw, Some(converted)))
        .expect("progress");
    clock.pass(Duration::from_secs(90));
    storage.maintain().expect("active");
    assert!(storage.read_stream(raw).expect("original").is_some());
    assert!(
        storage
            .read_stream(converted)
            .expect("conversion")
            .is_some()
    );
    for _ in 0..2 {
        storage
            .receive_input(ReceiveInput::Retain(raw, end(1).digest))
            .expect("retain authorized refusal");
    }
    clock.pass(Duration::from_secs(301));
    storage.maintain().expect("interrupted");
    assert!(storage.read_stream(raw).expect("original").is_some());
    assert!(
        storage
            .read_stream(converted)
            .expect("conversion")
            .is_none()
    );
}
