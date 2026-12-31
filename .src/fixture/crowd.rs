//! A Storage node in memory crowded with what a queue holds: Messages
//! published, claimed and handed on as waiting a retry or failed. What
//! `storage::due`'s tests and the module's timing program (`tests/measured`)
//! both read what is due from. Through the storage's public surface alone.

use std::sync::Arc;
use std::time::Duration;

use xcore::clock::Stepped;
use xcore::{AuditId, Clock, XmipJourneyId, XmipMessageId};

use super::{Counted, Memory};
use crate::EncryptedStore;
use crate::storage::{
    AuditEntry, AuditFacts, Claim, Embedded, Failure, HandOn, Hold, Publication, Wait,
    XmipJourneyEntryFacts, XmipJourneyEntryRecord, XmipJourneyFacts, XmipJourneyRecord,
    XmipMessageFacts, XmipMessageRecord, XmipStorage,
};

/// The queue every Message here is held in.
pub const QUEUE: u128 = 7;
/// How long a claim holds.
pub const LEASE: Duration = Duration::from_secs(30);
/// An hour, in nanoseconds: a retry not due while a test runs.
pub const HOUR: u64 = 3_600_000_000_000;

/// A Storage node in memory, its runtime database counting what it reads.
pub type Node = Embedded<Box<Counted>, Memory>;

/// An empty [`Node`] and the clock it is stepped by, a microsecond past the
/// epoch.
///
/// # Panics
///
/// Where the node does not open.
#[must_use]
pub fn node() -> (Node, Arc<Stepped>) {
    let keys = secret::Held::new(secret::fixture::Memory::default());
    let kek = secret::KekName::new("storage").expect("name");
    let clock = Arc::new(Stepped::at(1_000));
    let node = Embedded::over(
        EncryptedStore::open(Box::default(), &keys, &kek).expect("runtime"),
        EncryptedStore::open(Memory::default(), &keys, &kek).expect("administration"),
        EncryptedStore::open(Memory::default(), &keys, &kek).expect("audit"),
        Arc::clone(&clock) as Arc<dyn Clock>,
    )
    .expect("node");
    (node, clock)
}

/// The Messages of the Journeys `ids` published in one write, each held in
/// [`QUEUE`].
///
/// # Panics
///
/// Where the publication is refused.
pub fn published(node: &Node, ids: std::ops::Range<u128>) {
    node.publish(publication(ids)).expect("published");
}

/// The Publication of the Messages of the Journeys `ids`, each held in
/// [`QUEUE`], as [`published`] writes it.
#[must_use]
pub fn publication(ids: std::ops::Range<u128>) -> Publication {
    let journey = |id| XmipJourneyRecord {
        journey: XmipJourneyId::new(id),
        body: b"to send".to_vec(),
        facts: XmipJourneyFacts::default(),
    };
    let hold = |id| Hold {
        queue: QUEUE,
        journey: XmipJourneyId::new(id),
        body: Vec::new(),
    };
    Publication {
        message: XmipMessageRecord {
            message: XmipMessageId::new(ids.start),
            body: Vec::new(),
            facts: XmipMessageFacts::default(),
        },
        journeys: ids.clone().map(journey).collect(),
        held: ids.clone().map(hold).collect(),
        dead: None,
        audit: AuditEntry {
            id: AuditId::new(ids.start),
            body: Vec::new(),
            audited: None,
            facts: AuditFacts::default(),
        },
        claims: Vec::new(),
        lease_nanos: 0,
        hop: None,
    }
}

/// The Message of the Journey `id` claimed by `holder` and handed on as
/// `how` leaves it.
///
/// # Panics
///
/// Where the claim or the hand-on is refused.
pub fn handed_by(node: &Node, holder: &str, id: u128, how: impl FnOnce(&mut HandOn)) {
    let claim = node.claim(XmipJourneyId::new(id), holder, id, LEASE);
    let mut hand_on = next(node, hand_on(claim.expect("asked").expect("claimed")));
    how(&mut hand_on);
    assert!(node.hand_on(hand_on).expect("handed on").0);
}

/// `hand_on`, its entry the next of its Xmip Journey as `node` keeps it.
///
/// # Panics
///
/// Where the Xmip Journey cannot be read.
#[must_use]
pub fn next(node: &dyn XmipStorage, mut hand_on: HandOn) -> HandOn {
    let kept = node.read_journey_standing(hand_on.result.journey);
    let last = kept.expect("read").and_then(|kept| kept.last);
    hand_on.result.number = last.map_or(1, |last| last.number + 1);
    hand_on
}

/// The entry `number` of the Xmip Journey `journey`, saying `body`.
#[must_use]
pub fn entry(journey: XmipJourneyId, number: u32, body: &[u8]) -> XmipJourneyEntryRecord {
    XmipJourneyEntryRecord {
        journey,
        number,
        body: body.to_vec(),
        facts: XmipJourneyEntryFacts::default(),
    }
}

/// The hand-on of the Message `claim` holds, its Journey tried and nothing
/// else done, as [`handed_by`] starts it.
#[must_use]
pub fn hand_on(claim: Claim) -> HandOn {
    HandOn {
        result: entry(claim.journey, 1, b"tried"),
        claim,
        messages: Vec::new(),
        next: Vec::new(),
        leaves: Vec::new(),
        queued: Vec::new(),
        requeued: Vec::new(),
        failed: None,
        cleared: Vec::new(),
        waits: None,
        kept_for_nanos: None,
        audit: None,
        hop: None,
    }
}

/// A hand-on that waits `after_nanos` to be retried.
pub fn waits(after_nanos: u64) -> impl FnOnce(&mut HandOn) {
    move |hand_on| {
        hand_on.waits = Some(Wait {
            queue: QUEUE,
            after_nanos,
        });
    }
}

/// A hand-on that failed.
pub fn fails(hand_on: &mut HandOn) {
    hand_on.failed = Some(Failure {
        queue: QUEUE,
        reason: "refused".to_string(),
    });
}

/// A node holding three Messages due, `waiting` waiting an hour to be
/// retried and `failed` failed, each claimed by `holder`.
#[must_use]
pub fn crowded(holder: &str, waiting: u128, failed: u128) -> Node {
    let (node, _) = node();
    published(&node, 1..waiting + failed + 4);
    for id in 1..=waiting {
        handed_by(&node, holder, id, waits(HOUR));
    }
    for id in waiting + 1..=waiting + failed {
        handed_by(&node, holder, id, fails);
    }
    node
}
