//! A standby syncing the copies it takes (`follow`): once `SYNC` has passed
//! on the node's clock since it last synced, and never sooner; and the copy
//! that catches up a whole copy at once, so it is ready as it takes it.

use super::bootstrap::whole;
use super::*;
use crate::storage::standby::Shipped;
use crate::storage::standby::follow::{SYNC, Taking};
use xcore::Clock;
use xcore::clock::Stepped;

/// The least a stepped clock passes.
const NANOSECOND: Duration = Duration::from_nanos(1);

/// A Storage node listed alone, on a clock that moves only as it is
/// stepped.
fn stepped() -> (Arc<StorageNode>, Arc<Stepped>) {
    let authority = Authority::new();
    let own = Own::new();
    let keys = (
        Arc::clone(&own.keys),
        KekName::new("storage").expect("a name"),
    );
    let listed = ["127.0.0.1:1".to_string()];
    let clock = Arc::new(Stepped::default());
    let counted = Arc::clone(&clock) as Arc<dyn Clock>;
    let identity = authority.issue(&authority);
    let node = StorageNode::with_clock(
        own.engines.clone(),
        keys,
        &listed,
        &identity,
        timings(),
        counted,
    )
    .expect("a Storage node");
    (node, clock)
}

/// The write `number` of the runtime database, as its primary hands it on.
fn copy(number: u64) -> Shipped {
    let change = (b"copied".to_vec(), Some(number.to_be_bytes().to_vec()));
    Shipped::Copy(0, number, vec![change])
}

/// How many of `node`'s copies of the runtime database are synced.
fn synced(node: &StorageNode) -> usize {
    node.copies.since(0, 1, usize::MAX).expect("kept").len()
}

#[test]
fn a_standby_syncs_its_copies_once_its_sync_span_passed_and_never_sooner() {
    let (node, clock) = stepped();
    let mut taking = Taking::new(clock.monotonic_nanos());
    node.take(copy(1), &mut taking).expect("taken");
    assert_eq!(synced(&node), 0, "taken, not yet synced");
    clock.pass(SYNC.saturating_sub(NANOSECOND));
    node.take(copy(2), &mut taking).expect("taken");
    assert_eq!(synced(&node), 0, "a nanosecond short");
    clock.pass(NANOSECOND);
    node.take(copy(3), &mut taking).expect("taken");
    assert_eq!(
        synced(&node),
        3,
        "its span passed: every copy so far synced"
    );
    node.take(copy(4), &mut taking).expect("taken");
    assert_eq!(synced(&node), 3, "counted again from that sync");
}

#[test]
fn the_copy_that_catches_up_a_whole_copy_is_synced_at_once_and_ready_then() {
    let (node, clock) = stepped();
    let mut taking = Taking::new(clock.monotonic_nanos());
    // The primary took the runtime database's writes 1 and 2 while it
    // scanned: one state of it once they are replayed.
    let copied = [
        whole(1),
        Shipped::Copied(0, 1, 3),
        Shipped::Copied(1, 1, 1),
        Shipped::Copied(2, 1, 1),
    ];
    for frame in copied {
        node.take(frame, &mut taking).expect("taken");
    }
    node.take(copy(1), &mut taking).expect("taken");
    assert!(!node.bootstrap().is_ready(), "{}", node.said());

    // No time passes on its clock: an idle primary's next frame is a beat
    // away, so the copy that catches it up is synced as it is taken, and
    // it is ready then.
    node.take(copy(2), &mut taking).expect("taken");
    assert_eq!(node.bootstrap(), Bootstrap::Ready, "{}", node.said());
    assert_eq!(synced(&node), 2, "every copy synced, as ready says");
}
