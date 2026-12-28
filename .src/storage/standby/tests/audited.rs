//! The primary keeps the audit records a page at a time, and its standby
//! holds what was kept (open problem 719; ADR-0070, amendment 2026-12-27).

use xcore::AuditId;

use super::*;
use crate::storage::{AuditEntry, AuditFacts};

/// The records the keeper keeps at once.
const PAGE: u128 = 256;

fn record(id: u128) -> AuditEntry {
    AuditEntry {
        id: AuditId::new(id),
        body: format!("[[record]]\naudit_id = \"{id}\"\n\n").into_bytes(),
        audited: None,
        facts: AuditFacts::default(),
    }
}

#[test]
fn the_primary_keeps_each_page_and_its_successor_goes_on_from_the_last() {
    let authority = Authority::new();
    let (bound, listed) = listeners(2);
    let (first, second) = (Own::new(), Own::new());
    let at = (bound, listed.as_slice());
    let [(one, one_server), (two, two_server)] =
        settled([&first, &second], at, (&authority, peer_timings()), 1);
    let client = client(&listed, &authority);
    let position = |id: u128| {
        let kept = client.read_kept_audit(AuditId::new(id)).expect("read");
        kept.map(|kept| kept.facts.position)
    };
    let kept = |id: u128, at: u64| until(Duration::from_secs(5), || position(id) == Some(at));

    for id in 1..=PAGE {
        client.write_audit(&record(id)).expect("written");
    }
    assert!(kept(PAGE, 256), "kept by the primary: {:?}", position(PAGE));

    one.stop();
    one_server.stop();
    assert!(
        until(Duration::from_secs(5), || two.is_primary()),
        "{}",
        two.said()
    );
    for id in PAGE + 1..=2 * PAGE {
        client.write_audit(&record(id)).expect("written");
    }
    assert!(
        kept(PAGE + 1, 257),
        "one chain, gone on with: {:?}",
        position(PAGE + 1)
    );
    assert_eq!(position(1), Some(1), "what was kept was copied");
    two.stop();
    two_server.stop();
}
