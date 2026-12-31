//! A hand-on's audit record goes with it: once where it is asked again, its
//! answer lost, and not at all where the claim is another's.
use crate::fixture::crowd::{LEASE, hand_on, node, publication, published};
use crate::storage::XmipStorage;
use xcore::{AuditId, XmipJourneyId};

#[test]
fn a_hand_on_is_audited_once_however_often_it_is_asked() {
    let (node, _) = node();
    published(&node, 1..3);
    let chunk = 1024;
    let before = node.keep_audit(100, chunk).expect("the Publication's");
    let claim = node.claim(XmipJourneyId::new(1), "first", 1, LEASE);
    let mut asked = hand_on(claim.expect("asked").expect("claimed"));
    let mut audit = publication(1..2).audit;
    audit.id = AuditId::new(900);
    audit.audited = None;
    asked.audit = Some(Box::new(audit));

    let mut anothers = asked.clone();
    anothers.claim.token = 2;
    assert!(!node.hand_on(anothers).expect("answered").0, "another's");
    assert_eq!(node.keep_audit(100, chunk).expect("kept"), 0, "no act");

    for _ in 0..2 {
        assert!(node.hand_on(asked.clone()).expect("answered").0);
    }
    assert_eq!(node.keep_audit(100, chunk).expect("kept"), 1, "one act");
    assert_eq!(before, 1);
}
