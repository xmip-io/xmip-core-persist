//! A planned stop with several standbys, and what an operator finds of it
//! afterwards: a standby not named is never promoted while its primary
//! hands over, nor in the way of the one named; each turn is told once; and
//! a primary says when no other Storage node keeps its writes.

use super::*;
use crate::storage::standby::finding::Asking;
use crate::storage::standby::{Turn, Turned};

/// Three Storage nodes of one history at epoch 1, none settling on its own:
/// the one not named, listed first, the primary, and the one it names.
fn three(authority: &Authority) -> [(Arc<StorageNode>, StorageServer); 3] {
    let (bound, listed) = listeners(3);
    let mut nodes = bound
        .into_iter()
        .map(|listener| served_by(&Own::new(), (listener, &listed), authority, peer_timings()));
    let nodes = [(); 3].map(|()| nodes.next().expect("three"));
    let primary = &nodes[1].0;
    primary.promote(1).expect("promoted");
    for (standby, _) in [&nodes[0], &nodes[2]] {
        standby
            .copies
            .restart(primary.copies.history(), primary.copies.next());
        standby.keep_epoch(1).expect("kept");
    }
    nodes
}

fn stopped<const COUNT: usize>(nodes: [(Arc<StorageNode>, StorageServer); COUNT]) {
    for (node, server) in nodes {
        node.stop();
        server.stop();
    }
}

#[test]
fn a_standby_holding_as_much_is_not_promoted_while_its_primary_stops_in_order() {
    let authority = Authority::new();
    let nodes = three(&authority);
    let [(other, _), (primary, _), _] = &nodes;
    // An operation under way: the primary drains, and may write yet what it
    // hands the one it names alone.
    let under_way = primary.lent().expect("the primary's databases");
    let stopping = {
        let primary = Arc::clone(primary);
        std::thread::spawn(move || primary.stop())
    };
    assert!(until(Duration::from_secs(5), || primary.stopping()));
    let saw = other.standings();
    assert_eq!(saw.len(), 3, "every one listed answers");
    assert!(saw.iter().all(|one| !one.standing.primary));
    assert!(!other.promoting(&saw, 1), "{}", other.said());
    let refused = other
        .unrivalled(2, Asking::Elected)
        .expect_err("handing over");
    assert!(refused.to_string().contains("hands over"), "{refused}");
    drop(under_way);
    stopping.join().expect("stopped");
    assert!(
        other.standings().iter().all(|one| !one.standing.stopping),
        "over once the stop has said who succeeds it"
    );
    stopped(nodes);
}

#[test]
fn a_standby_asking_for_the_epoch_its_named_successor_kept_is_not_in_its_way() {
    let authority = Authority::new();
    let nodes = three(&authority);
    let [(other, _), (primary, _), (named, _)] = &nodes;
    primary.stop();
    named.keep_epoch(2).expect("kept");
    other.promise(2);
    named
        .unrivalled(
            2,
            Asking::Named {
                acknowledged: Some(1),
            },
        )
        .expect("the primary read its epoch kept");
    // The other asks after the epoch was kept: refused, so one is promoted.
    assert!(other.unrivalled(2, Asking::Elected).is_err());
    // Not acknowledged, the other may have asked before it was kept.
    let unheard = Asking::Named { acknowledged: None };
    assert!(named.unrivalled(2, unheard).is_err());
    other.promise(0);
    assert_eq!(other.standing().epoch, 1, "an epoch asked for is not met");
    stopped(nodes);
}

/// What `node` was told from now on.
fn told(node: &StorageNode) -> Arc<std::sync::Mutex<Vec<Turned>>> {
    let kept = Arc::new(std::sync::Mutex::new(Vec::new()));
    let keeping = Arc::clone(&kept);
    node.recording(move |turned| {
        xcore::lock::Locked::locked(&*keeping).push(turned);
    });
    kept
}

/// The turns in `kept` and the epoch of each, once there are `count`.
fn turns(kept: &std::sync::Mutex<Vec<Turned>>, count: usize) -> Vec<(Turn, u64)> {
    let read = || xcore::lock::Locked::locked(kept).clone();
    assert!(
        until(Duration::from_secs(5), || read().len() >= count),
        "{:?}",
        read()
    );
    read().iter().map(|one| (one.turn, one.epoch)).collect()
}

#[test]
fn a_hand_over_is_told_by_both_and_a_primary_says_what_no_other_keeps() {
    let authority = Authority::new();
    let (mut bound, listed) = listeners(2);
    let owns = [Own::new(), Own::new()];
    let second = bound.pop().expect("two");
    let first = bound.pop().expect("one");
    let (one, one_server) = served_by(&owns[0], (first, &listed), &authority, peer_timings());
    let (two, two_server) = served_by(&owns[1], (second, &listed), &authority, peer_timings());
    let (by_one, by_two) = (told(&one), told(&two));
    for node in [&one, &two] {
        node.start(Duration::from_secs(5)).expect("started");
    }
    let copied = || one.uncopied() == 0 && following(&two);
    assert!(until(Duration::from_secs(5), copied), "{}", one.said());
    assert!(!one.said().contains("kept on no other"), "{}", one.said());
    assert_eq!(two.uncopied(), 0, "a standby knows of none");

    one.stop();
    one_server.stop();
    let handed = [(Turn::Promoted, 1), (Turn::HandedOver, 1)];
    assert_eq!(turns(&by_one, 2), handed);
    assert_eq!(turns(&by_two, 1), [(Turn::Promoted, 2)]);
    let said = xcore::lock::Locked::locked(&*by_one)[1].said.clone();
    assert!(
        said.contains(&listed[1]) && said.contains("epoch 2"),
        "{said}"
    );
    // Its standby stopped, no copy of what it writes exists.
    assert!(until(Duration::from_secs(5), || two.uncopied() == 1));
    assert!(two.said().contains("kept on no other"), "{}", two.said());

    // Back, it follows; its primary gone without a word, it says so.
    let (back, back_server) = rejoined(&owns[0], (&listed, 0), &authority);
    let by_back = told(&back);
    let copied = || two.uncopied() == 0 && following(&back);
    assert!(until(Duration::from_secs(5), copied), "{}", two.said());
    killed((two, two_server));
    assert_eq!(turns(&by_back, 1), [(Turn::PrimaryLost, 2)]);
    back.stop();
    back_server.stop();
}

#[test]
fn a_primary_stopped_with_no_standby_says_none_succeeds_it() {
    let authority = Authority::new();
    let nodes = three(&authority);
    let kept = told(&nodes[1].0);
    nodes[1].0.stop();
    nodes[1].0.stop();
    assert_eq!(turns(&kept, 1), [(Turn::Unsucceeded, 1)], "told once");
    stopped(nodes);
}
