//! The whole parent is one decision, even if the last child conflicts.

use xcore::{JourneyId, MessageId};

use crate::fixture::crowd::{QUEUE, node, publication};
use crate::storage::XmipStorage;

#[test]
fn a_debatch_keeps_input_order_and_retries_without_repeating_audit_or_holds() {
    let (storage, _) = node();
    let parent = MessageId::new(9);
    let children = vec![publication(5..6), publication(1..3)];
    for _ in 0..2 {
        let (_, durable) = storage
            .publish_batch(parent, children.clone())
            .expect("published");
        durable.wait().expect("durable");
    }
    let mut reversed = children.clone();
    reversed.reverse();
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
    let parent = MessageId::new(9);
    storage
        .publish(publication(2..3))
        .expect("independent publication");
    let children = vec![publication(1..2), publication(2..3)];
    assert!(storage.publish_batch(parent, children).is_err());
    assert!(
        storage
            .read_message(MessageId::new(1))
            .expect("read")
            .is_none()
    );
    assert!(
        storage
            .read_journey(JourneyId::new(1))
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
    let parent = MessageId::new(9);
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
