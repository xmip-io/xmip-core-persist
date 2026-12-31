//! The debugger held to the millisecond rule: a wait on it — a node's —
//! woken within a millisecond of the operator's Resume being asked, beside
//! a plain wake measured in the same rounds (`super::Waiting`).

use std::sync::Arc;

use debugger::{Breakpoint, Change, Read, XmipPausedJourney, of_subscription};
use xcore::latency::Rounds;
use xmip_core_persist::fixture::crowd::node;
use xmip_core_persist::storage::{AdministrationStorage as _, Position, Watched};

use super::{ROUNDS, WAKES, Waiting};

#[test]
fn a_wait_on_the_debugger_is_woken_within_a_millisecond_of_a_resume_asked() {
    let (node, _) = node();
    let node = Arc::new(node);
    let change = |change: Change| node.change_debugger(&change).expect("changed");
    let by = "CN=alice".to_string();
    change(Change::Activate { by: by.clone() });
    let at = configure::fixture::test_cluster().node_scope(0);
    change(Change::Set(Breakpoint {
        id: 7,
        scope: of_subscription(&at, "Orders"),
        all: true,
        ..Breakpoint::default()
    }));
    for journey in 1..=u128::from(ROUNDS) {
        assert!(change(Change::Pause(XmipPausedJourney {
            journey,
            breakpoint: 7,
            ..XmipPausedJourney::default()
        })));
    }
    let standing = node.read_debugger(&Read::default()).expect("read");
    let revision = standing.activation.revision;
    let (waiting, mut rounds) = (Waiting::on(&node), Rounds::crossing(WAKES));
    for round in 0..ROUNDS {
        let seen = Position {
            watched: Watched::Debugger,
            at: revision + round,
        };
        waiting.round(&mut rounds, seen, || {
            assert!(change(Change::Resume {
                journey: u128::from(round) + 1,
                by: by.clone(),
            }));
        });
    }
    rounds.hold("a wait on the debugger woken after a Resume was asked");
}
