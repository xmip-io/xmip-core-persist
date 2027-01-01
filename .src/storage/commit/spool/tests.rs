use std::sync::Arc;

use crate::Engine;
use crate::fixture::Memory;
use crate::fixture::crowd::{QUEUE, node, publication};
use crate::storage::{Embedded, XmipStorage, XmipStreamChunk};
use xcore::{XmipMessageId, XmipStreamId};

#[test]
fn an_expired_private_child_behind_a_sealed_one_is_still_reclaimed() {
    let (storage, clock) = node();
    for id in 1..=2 {
        let parent = XmipMessageId::new(700 + id);
        let mut child = publication(id..id + 1);
        child.message.facts.stream = Some(id);
        storage
            .prepare_child(
                parent,
                0,
                child,
                XmipStreamChunk {
                    stream: XmipStreamId::new(id),
                    index: 0,
                    bytes: vec![7].into(),
                },
            )
            .expect("prepared");
    }
    let sealed = XmipMessageId::new(701);
    assert!(!storage.has_publication(sealed).expect("private"));
    storage.seal_children(sealed, 1).expect("sealed");
    assert!(storage.has_publication(sealed).expect("sealed"));
    clock.pass(std::time::Duration::from_secs(600));
    storage
        .discard_record(sealed, XmipStreamId::new(1))
        .expect("late discard drives sweep");
    assert!(
        storage
            .read_stream(XmipStreamId::new(1))
            .expect("protected")
            .is_some()
    );
    assert!(
        storage
            .read_stream(XmipStreamId::new(2))
            .expect("abandoned")
            .is_none()
    );
    assert!(storage.seal_children(XmipMessageId::new(702), 1).is_err());
    assert!(
        storage
            .release_children()
            .expect("sealed group still works")
    );
}

/// What sealed them died before it released them. Until 2026-12-25 a
/// standalone Storage published them only once another Debatch was received.
#[test]
fn storage_opened_again_publishes_every_child_sealed_before_it_stopped() {
    let engines: [Arc<dyn Engine>; 3] = std::array::from_fn(|_| {
        let engine: Arc<dyn Engine> = Arc::new(Memory::default());
        engine
    });
    let keys = secret::Held::new(secret::fixture::Memory::default());
    let kek = secret::KekName::new("storage").expect("name");
    let opened = || {
        let [runtime, administration, audit] = engines.each_ref().map(Arc::clone);
        Embedded::open(runtime, administration, audit, &keys, &kek).expect("opened")
    };
    let storage = opened();
    let parent = XmipMessageId::new(700);
    for id in 1..=130 {
        let mut child = publication(id..id + 1);
        child.message.facts.stream = Some(id);
        let chunk = XmipStreamChunk {
            stream: XmipStreamId::new(id),
            index: 0,
            bytes: vec![7].into(),
        };
        let index = u64::try_from(id - 1).expect("index");
        (storage.prepare_child(parent, index, child, chunk)).expect("prepared");
    }
    storage.seal_children(parent, 130).expect("sealed");
    drop(storage);
    let again = opened();
    assert_eq!(again.read_held(QUEUE, 0, 1).expect("held").count, 130);
    assert!(!again.release_children().expect("nothing left"));
}

#[test]
fn releasing_through_a_parent_leaves_later_groups_for_their_own_workers() {
    let (storage, _) = node();
    for id in 1..=3 {
        let parent = XmipMessageId::new(700 + id);
        let mut child = publication(id..id + 1);
        child.message.facts.stream = Some(id);
        storage
            .prepare_child(
                parent,
                0,
                child,
                XmipStreamChunk {
                    stream: XmipStreamId::new(id),
                    index: 0,
                    bytes: vec![7].into(),
                },
            )
            .expect("prepared");
        storage.seal_children(parent, 1).expect("sealed");
    }
    let second = XmipMessageId::new(702);
    assert!(storage.release_through(second).expect("first"));
    assert!(!storage.release_through(second).expect("second"));
    assert!(!storage.release_through(second).expect("retry"));
    assert_eq!(storage.read_held(QUEUE, 0, 100).expect("released").count, 2);
    assert!(storage.release_children().expect("third"));
}

#[test]
fn the_decision_precedes_every_delivery_and_recovery_continues_at_the_next_child() {
    let (storage, clock) = node();
    let parent = XmipMessageId::new(700);
    let add = |id| {
        let mut child = publication(id..id + 1);
        child.message.facts.stream = Some(id);
        storage.prepare_child(
            parent,
            u64::try_from(id - 1).expect("index"),
            child,
            XmipStreamChunk {
                stream: XmipStreamId::new(id),
                index: 0,
                bytes: vec![7].into(),
            },
        )
    };
    for id in 1..=70 {
        add(id).expect("prepared");
    }
    add(70).expect("retry");
    let mut other = publication(80..81);
    other.message.facts.stream = Some(1);
    assert!(
        storage
            .publish_records(parent, vec![other], vec![1])
            .is_err()
    );
    assert!(storage.seal_children(parent, 71).is_err());
    assert!(!storage.release_children().expect("uncommitted"));
    assert_eq!(storage.read_held(QUEUE, 0, 100).expect("empty").count, 0);
    for _ in 0..2 {
        storage.seal_children(parent, 70).expect("decision");
    }
    storage
        .discard_record(parent, XmipStreamId::new(1))
        .expect("late");
    clock.pass(std::time::Duration::from_secs(600));
    assert!(storage.release_children().expect("page"));
    assert_eq!(storage.read_held(QUEUE, 0, 100).expect("first").count, 64);
    storage.maintain().expect("resume");
    assert!(!storage.release_children().expect("empty"));
    assert_eq!(storage.read_held(QUEUE, 0, 100).expect("all").count, 70);
    assert_eq!(storage.keep_audit(100, 40960).expect("audit"), 70);
}
