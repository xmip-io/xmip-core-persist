//! A batch its far end sends again whole is one decision.

use xcore::{XmipMessageId, XmipStreamId};

use crate::fixture::crowd::{node, publication};
use crate::storage::{
    BatchInput, ReceiveInput, XmipReceiveStreams, XmipStorage, XmipStreamChunk, XmipStreamDigest,
    XmipStreamRecord,
};

/// The Message `id` of a Stream of its own, private in `storage` until it is
/// published.
fn input(storage: &dyn XmipStorage, id: u128) -> BatchInput {
    let stream = XmipStreamId::new(id);
    let mut digest = XmipStreamDigest::default();
    digest.update(&[7]);
    let digest = digest.finish();
    let piece = XmipStreamChunk {
        stream,
        index: 0,
        bytes: vec![7].into(),
    };
    let end = XmipStreamRecord {
        stream,
        chunks: 1,
        length: 1,
        digest,
        written_unix_nanos: 0,
    };
    storage
        .receive_input(ReceiveInput::Append(piece, Some(end)))
        .expect("received");
    let mut publication = publication(id..id + 1);
    publication.message.message = XmipMessageId::new(1000 + id);
    publication.message.facts.stream = Some(id);
    BatchInput {
        digest,
        streams: XmipReceiveStreams {
            checkpoint: None,
            original: stream,
            converted: None,
            received: None,
        },
        write: publication.into(),
    }
}

#[test]
fn a_batch_is_published_whole_or_not_at_all_and_once() {
    let (storage, _clock) = node();
    let first = input(&storage, 1);
    let mut wrong = input(&storage, 2);
    wrong.streams.original = XmipStreamId::new(9);
    assert!(storage.publish_inputs(vec![first.clone(), wrong]).is_err());
    let published = |id: u128| {
        storage
            .has_publication(XmipMessageId::new(1000 + id))
            .expect("asked")
    };
    assert!(!published(1), "nothing of the refused batch");

    let batch = vec![first, input(&storage, 3)];
    for asked in ["first", "again after a lost answer"] {
        let (_, durable) = storage.publish_inputs(batch.clone()).expect(asked);
        durable.wait().expect("durable");
    }
    assert!(published(1) && published(3));
    assert!(storage.publish_inputs(Vec::new()).is_err(), "no batch");
}
