use debugger::{
    Breakpoint, Change, MOST_BREAKPOINTS, Read, Standing, Which, XmipPausedJourney, of_subscription,
};

use super::*;
use crate::storage::{Position, Waiter, Watched};

fn at(id: u128) -> Breakpoint {
    Breakpoint {
        id,
        scope: of_subscription(&holder(0), "Orders"),
        by: "CN=alice".to_string(),
        ..Breakpoint::default()
    }
}

fn change(node: &Node, change: &Change) -> bool {
    node.change_debugger(change).expect("changed")
}

fn activate(node: &Node, active: bool) -> bool {
    let by = "CN=alice".to_string();
    change(
        node,
        &if active {
            Change::Activate { by }
        } else {
            Change::Deactivate { by }
        },
    )
}

fn pause(node: &Node, journey: u128, breakpoint: u128) -> bool {
    let paused = XmipPausedJourney {
        journey,
        breakpoint,
        kept: vec![1],
        ..XmipPausedJourney::default()
    };
    change(node, &Change::Pause(paused))
}

fn resume(node: &Node, journey: u128, by: &str) -> bool {
    let by = by.to_string();
    change(node, &Change::Resume { journey, by })
}

fn read(node: &Node, which: Which, after: u64, most: u32) -> Standing {
    let read = Read { which, after, most };
    node.read_debugger(&read).expect("read")
}

fn journeys(standing: &Standing) -> Vec<u128> {
    standing.paused.iter().map(|one| one.journey).collect()
}

#[test]
fn one_journey_pauses_at_a_breakpoint_until_resumed_and_every_one_where_it_says_all() {
    let (node, _) = node();
    change(&node, &Change::Set(at(7)));
    assert!(!pause(&node, 1, 7), "not active: nothing pauses");
    assert!(activate(&node, true) && !activate(&node, true));
    assert!(pause(&node, 1, 7) && pause(&node, 1, 7), "asked again");
    assert!(!pause(&node, 2, 7), "one at a time");
    assert!(!pause(&node, 2, 8), "no such breakpoint");
    assert_eq!(read(&node, Which::Paused, 0, 0).breakpoints[0].hits, 2);
    assert!(resume(&node, 1, "CN=bo") && resume(&node, 1, "CN=bo"));
    assert!(!resume(&node, 1, "CN=alice") && !resume(&node, 9, "CN=bo"));
    assert!(pause(&node, 3, 7), "resumed, it holds no other back");
    assert_eq!(journeys(&read(&node, Which::Paused, 0, 9)), [3]);
    assert_eq!(journeys(&read(&node, Which::Resumed, 0, 9)), [1]);
    assert!(change(&node, &Change::Release { journey: 1 }));
    assert!(!change(&node, &Change::Release { journey: 1 }));
    assert_eq!(journeys(&read(&node, Which::One(3), 0, 0)), [3]);

    let all = Breakpoint { all: true, ..at(8) };
    change(&node, &Change::Set(all));
    for journey in 10..15 {
        assert!(pause(&node, journey, 8));
    }
    let first = read(&node, Which::Paused, 0, 2);
    assert_eq!(journeys(&first), [3, 10], "by the page, oldest first");
    let next = read(&node, Which::Paused, first.paused[1].place, 9);
    assert_eq!(journeys(&next), [11, 12, 13, 14]);
}

#[test]
fn deactivating_resumes_every_paused_journey_and_activating_again_pauses_none_of_them() {
    let (node, _) = node();
    activate(&node, true);
    change(&node, &Change::Set(at(7)));
    assert!(pause(&node, 1, 7));
    assert!(activate(&node, false) && activate(&node, true));
    assert_eq!(journeys(&read(&node, Which::Paused, 0, 9)), [0; 0]);
    assert_eq!(journeys(&read(&node, Which::Resumed, 0, 9)), [1]);
    assert!(pause(&node, 2, 7), "the breakpoint stands");
    assert!(change(&node, &Change::Remove { breakpoint: 7 }));
    assert!(!change(&node, &Change::Remove { breakpoint: 7 }));
    assert_eq!(journeys(&read(&node, Which::Paused, 0, 9)), [2], "stays");
}

#[test]
fn a_breakpoint_that_cannot_be_and_one_too_many_are_refused_and_nothing_written() {
    let (node, _) = node();
    let wrong = [
        Breakpoint {
            scope: format!(
                "{}/SendPort/Orders",
                configure::fixture::test_cluster().scope()
            ),
            ..at(1)
        },
        Breakpoint {
            expression: Some("message.Customer == (".to_string()),
            ..at(1)
        },
    ];
    for one in wrong {
        node.change_debugger(&Change::Set(one))
            .expect_err("refused");
    }
    assert_eq!(read(&node, Which::Paused, 0, 9), Standing::default());
    for id in 0..u128::try_from(MOST_BREAKPOINTS).expect("a count") {
        change(&node, &Change::Set(at(id)));
    }
    let many = node.change_debugger(&Change::Set(at(1000)));
    let why = many.expect_err("one too many").to_string();
    assert!(why.contains("remove one first"), "{why}");
    assert!(change(&node, &Change::Set(at(3))), "set anew");
}

#[test]
fn a_wait_on_the_debugger_is_answered_by_its_change_and_not_by_a_hit_that_passes() {
    let (node, _) = node();
    activate(&node, true);
    let late = Breakpoint {
        from_hit: 2,
        ..at(7)
    };
    change(&node, &Change::Set(late));
    let before = read(&node, Which::Paused, 0, 0).activation.revision;
    let stands = |node: &Node| {
        let seen = [Position {
            watched: Watched::Debugger,
            at: 0,
        }];
        let waiter = Arc::new(Waiter::new());
        let moved = node.wait_queues(&seen, (LEASE, 0), &waiter).expect("moved");
        moved[0].position.at
    };
    assert_eq!(stands(&node), before);
    assert!(!pause(&node, 1, 7));
    assert_eq!(stands(&node), before);
    assert!(pause(&node, 2, 7));
    assert_eq!(stands(&node), before + 1);
}
