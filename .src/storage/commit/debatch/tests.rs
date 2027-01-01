//! The whole parent is one decision, even if the last child conflicts.

use xcore::{XmipJourneyId, XmipMessageId};

use crate::fixture::crowd::{QUEUE, node, publication};
use crate::storage::XmipStorage;

#[test]
fn abandoned_children_expire_in_pages_while_renewed_and_published_streams_survive() {
    use crate::storage::XmipStreamChunk;
    use std::time::Duration;
    use xcore::XmipStreamId;
    let (storage, clock) = node();
    let abandoned = XmipMessageId::new(88);
    let live = XmipMessageId::new(89);
    let stage = |parent, id| {
        storage
            .stage_record(
                parent,
                XmipStreamChunk {
                    stream: XmipStreamId::new(id),
                    index: 0,
                    bytes: vec![1].into(),
                },
            )
            .expect("stage");
    };
    for id in 1..=70 {
        stage(abandoned, id);
    }
    stage(live, 100);
    clock.pass(Duration::from_secs(240));
    storage.renew_records(live).expect("renew");
    clock.pass(Duration::from_secs(61));
    storage.maintain().expect("first sweep");
    assert!((1..=70).any(|id| {
        storage
            .read_stream(XmipStreamId::new(id))
            .expect("remaining")
            .is_some()
    }));
    clock.pass(Duration::from_secs(2));
    storage.maintain().expect("second sweep");
    storage.renew_records(live).expect("still live");
    for id in 1..=70 {
        let stream = XmipStreamId::new(id);
        assert!(storage.read_stream(stream).expect("stream").is_none());
        assert!(storage.read_chunk(stream, 0).expect("chunk").is_none());
    }
    assert!(storage.renew_records(abandoned).is_err());
    let mut child = publication(1..2);
    child.message.facts.stream = Some(1);
    assert!(
        storage
            .publish_records(abandoned, vec![child.clone()], vec![1])
            .is_err()
    );
    child.message.facts.stream = Some(100);
    storage
        .publish_records(live, vec![child], vec![100])
        .expect("publish")
        .1
        .wait()
        .expect("durable");
    clock.pass(Duration::from_secs(600));
    storage
        .discard_record(live, XmipStreamId::new(100))
        .expect("late");
    assert!(
        storage
            .read_chunk(XmipStreamId::new(100), 0)
            .expect("published")
            .is_some()
    );
}

#[test]
fn inline_children_are_atomic_and_a_retry_checks_the_bytes() {
    use crate::storage::XmipStreamChunk;
    use xcore::XmipStreamId;
    let (storage, _) = node();
    let parent = XmipMessageId::new(77);
    let stream = XmipStreamId::new(222);
    let chunk = XmipStreamChunk {
        stream,
        index: 0,
        bytes: vec![1, 2].into(),
    };
    let mut child = publication(1..2);
    child.message.facts.stream = Some(222);
    let mut changed = chunk.clone();
    let mut longer = Vec::from(changed.bytes.clone());
    longer.push(3);
    changed.bytes = longer.into();
    assert!(
        storage
            .publish_inline(
                parent,
                vec![child.clone(), child.clone()],
                vec![chunk.clone(), changed.clone()]
            )
            .is_err()
    );
    assert!(storage.read_chunk(stream, 0).expect("rollback").is_none());
    for _ in 0..2 {
        storage
            .publish_inline(parent, vec![child.clone()], vec![chunk.clone()])
            .expect("publish")
            .1
            .wait()
            .expect("durable");
    }
    assert!(
        storage
            .publish_inline(parent, vec![child], vec![changed])
            .is_err()
    );
    assert_eq!(storage.read_chunk(stream, 0).expect("child"), Some(chunk));
    assert!(storage.renew_records(parent).is_err());
    assert_eq!(storage.keep_audit(10, 4096).expect("audit"), 1);
}

#[test]
fn a_rejected_debatch_leaves_no_child_streams_and_a_retry_cannot_replace_them() {
    use crate::storage::XmipStreamChunk;
    use xcore::XmipStreamId;

    let (storage, _) = node();
    let parent = XmipMessageId::new(88);
    let stream = XmipStreamId::new(444);
    let part = XmipStreamChunk {
        stream,
        index: 0,
        bytes: b"one".to_vec().into(),
    };
    let mut children = vec![publication(1..2), publication(2..3)];
    children[0].message.facts.stream = Some(444);
    children[1].message.facts.stream = Some(445);
    storage.stage_record(parent, part.clone()).expect("stage");
    storage.stage_record(parent, part.clone()).expect("retry");
    storage
        .discard_record(XmipMessageId::new(89), stream)
        .expect("other parent");
    assert_eq!(
        storage.read_chunk(stream, 0).expect("private"),
        Some(part.clone())
    );
    assert!(
        storage
            .publish_records(parent, children.clone(), vec![444, 444])
            .is_err()
    );
    storage.discard_record(parent, stream).expect("discard");
    assert_eq!(storage.read_stream(stream).expect("record"), None);
    assert_eq!(storage.read_chunk(stream, 0).expect("chunk"), None);
    let mut second = part.clone();
    second.stream = XmipStreamId::new(445);
    storage.stage_record(parent, part.clone()).expect("stage");
    storage.stage_record(parent, second).expect("stage");
    let mut streams = vec![444, 445];
    for _ in 0..2 {
        storage
            .publish_records(parent, children.clone(), streams.clone())
            .expect("publish")
            .1
            .wait()
            .expect("durable");
    }
    storage
        .discard_record(parent, stream)
        .expect("late discard");
    streams.reverse();
    assert!(storage.publish_records(parent, children, streams).is_err());
    assert_eq!(storage.read_chunk(stream, 0).expect("chunk"), Some(part));
    assert_eq!(storage.keep_audit(10, 4096).expect("audit"), 2);
}

#[test]
fn a_debatch_keeps_input_order_and_retries_without_repeating_audit_or_holds() {
    let (storage, _) = node();
    let parent = XmipMessageId::new(9);
    let children = vec![publication(5..6), publication(1..3)];
    for _ in 0..2 {
        let (_, durable) = storage
            .publish_batch(parent, children.clone())
            .expect("published");
        durable.wait().expect("durable");
    }
    let mut reversed = children.clone();
    reversed.reverse();
    assert!(storage.has_publication(parent).expect("committed batch"));
    assert!(storage.publish_batch(parent, reversed).is_err());
    assert!(
        storage
            .publish_batch(parent, vec![publication(7..8)])
            .is_err()
    );
    let mut changed = children;
    changed[1].audit.id = xcore::AuditId::new(42);
    assert!(storage.publish_batch(parent, changed).is_err());
    let queue = storage.read_held(QUEUE, 0, 10).expect("held");
    let ids: Vec<_> = queue.held.iter().map(|h| h.hold.journey.value()).collect();
    assert_eq!(ids, [5, 1, 2]);
    assert_eq!(storage.keep_audit(10, 4096).expect("audit"), 2);
}

#[test]
fn a_conflict_on_the_last_child_rolls_back_the_whole_debatch() {
    let (storage, _) = node();
    let parent = XmipMessageId::new(9);
    storage
        .publish(publication(2..3))
        .expect("independent publication");
    let children = vec![publication(1..2), publication(2..3)];
    assert!(storage.publish_batch(parent, children).is_err());
    assert!(
        storage
            .read_message(XmipMessageId::new(1))
            .expect("read")
            .is_none()
    );
    assert!(
        storage
            .read_journey(XmipJourneyId::new(1))
            .expect("read")
            .is_none()
    );
    assert_eq!(storage.read_held(QUEUE, 0, 10).expect("held").count, 1);
    assert_eq!(storage.keep_audit(10, 4096).expect("audit"), 1);
    storage
        .publish_batch(parent, vec![publication(1..2)])
        .expect("retry");
    assert_eq!(storage.read_held(QUEUE, 0, 10).expect("held").count, 2);
}

#[test]
fn a_debatch_refuses_empty_or_reused_identifiers() {
    let (storage, _) = node();
    let parent = XmipMessageId::new(9);
    for children in [
        vec![],
        vec![publication(9..10)],
        vec![publication(1..2), publication(1..2)],
        vec![publication(1..3), publication(2..3)],
    ] {
        assert!(storage.publish_batch(parent, children).is_err());
    }
    assert_eq!(storage.read_held(QUEUE, 0, 10).expect("held").count, 0);
    assert_eq!(storage.keep_audit(10, 4096).expect("audit"), 0);
}
