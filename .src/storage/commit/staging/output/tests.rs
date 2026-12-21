use crate::fixture::crowd::node;
use crate::storage::{StreamChunk, StreamDigest, StreamRecord, XmipStorage};
use std::time::Duration;
use xcore::StreamId;

fn piece(id: u128, index: u32) -> StreamChunk {
    StreamChunk {
        stream: StreamId::new(id),
        index,
        bytes: vec![7],
    }
}

fn end(id: u128) -> StreamRecord {
    let mut digest = StreamDigest::default();
    digest.update(&[7, 7]);
    StreamRecord {
        stream: StreamId::new(id),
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
    let stream = StreamId::new(1);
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
            .read_chunk(StreamId::new(1), 0)
            .expect("gone")
            .is_none()
    );
    assert!(
        storage
            .read_chunk(StreamId::new(2), 0)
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
    let id = StreamId::new(3);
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
                .read_chunk(StreamId::new(2), index)
                .expect("gone")
                .is_none()
        );
    }
}
