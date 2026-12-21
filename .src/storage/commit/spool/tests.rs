use crate::fixture::crowd::{QUEUE, node, publication};
use crate::storage::{StreamChunk, XmipStorage};
use xcore::{MessageId, StreamId};

#[test]
fn the_decision_precedes_every_delivery_and_recovery_continues_at_the_next_child() {
    let (storage, clock) = node();
    let parent = MessageId::new(700);
    let add = |id| {
        let mut child = publication(id..id + 1);
        child.message.facts.stream = Some(id);
        storage.prepare_child(
            parent,
            u64::try_from(id - 1).expect("index"),
            child,
            StreamChunk {
                stream: StreamId::new(id),
                index: 0,
                bytes: vec![7],
            },
        )
    };
    for id in 1..=70 {
        add(id).expect("prepared");
    }
    add(70).expect("retry");
    assert!(storage.seal_children(parent, 71).is_err());
    assert!(!storage.release_children().expect("uncommitted"));
    assert_eq!(storage.read_held(QUEUE, 0, 100).expect("empty").count, 0);
    for _ in 0..2 {
        storage.seal_children(parent, 70).expect("decision");
    }
    storage
        .discard_record(parent, StreamId::new(1))
        .expect("late");
    clock.pass(std::time::Duration::from_secs(600));
    assert!(storage.release_children().expect("page"));
    assert_eq!(storage.read_held(QUEUE, 0, 100).expect("first").count, 64);
    storage.maintain().expect("resume");
    assert!(!storage.release_children().expect("empty"));
    assert_eq!(storage.read_held(QUEUE, 0, 100).expect("all").count, 70);
    assert_eq!(storage.keep_audit(100, 40960).expect("audit"), 70);
}
