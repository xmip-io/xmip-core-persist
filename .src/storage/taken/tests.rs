//! A successful claim must survive every dependent-read outcome.
use super::*;
use crate::fixture::crowd::{LEASE, QUEUE, node, publication};
use crate::storage::standby::{Delegated, Lent};
use crate::storage::wire::{Answer, Request};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use xcore::XmipJourneyId;

#[test]
fn read_failures_and_panics_return_the_claim_that_must_be_settled() {
    for panics in [false, true] {
        let (node, _) = node();
        node.publish(publication(1..2)).expect("published");
        let storage: Arc<dyn XmipStorage> = Arc::new(node);
        let calls = Arc::new(AtomicUsize::new(0));
        let read = Arc::clone(&calls);
        let lent = Arc::clone(&storage);
        let delegated = Delegated(Box::new(move || {
            if read.fetch_add(1, Ordering::SeqCst) != 0 {
                assert!(!panics, "the dependent read panicked");
                return Err(PersistError::engine("test", "the dependent read failed"));
            }
            Ok(Lent::free(Arc::clone(&lent)))
        }));
        let taken = take(
            &delegated,
            QUEUE,
            0,
            (XmipJourneyId::new(1), "node", 1),
            LEASE,
            None,
        )
        .expect("the claim answered")
        .expect("claimed");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        match &taken.work {
            Err(ReadWorkError::Panicked(why)) if panics => assert!(why.contains("panicked")),
            Err(ReadWorkError::Unanswered(why)) if !panics => assert!(why.contains("failed")),
            other => panic!("the read outcome was lost: {other:?}"),
        }
        assert!(storage.release(&taken.claim).expect("claim still owned"));
    }
}

#[test]
fn a_refused_claim_reads_nothing() {
    let (storage, _) = node();
    storage.publish(publication(1..2)).expect("published");
    let id = XmipJourneyId::new(1);
    storage
        .claim(id, "first", 1, LEASE)
        .expect("asked")
        .expect("claimed");
    let calls = Arc::new(AtomicUsize::new(0));
    let read = Arc::clone(&calls);
    let storage: Arc<dyn XmipStorage> = Arc::new(storage);
    let delegated = Delegated(Box::new(move || {
        read.fetch_add(1, Ordering::SeqCst);
        Ok(Lent::free(Arc::clone(&storage)))
    }));
    assert!(
        take(&delegated, QUEUE, 0, (id, "second", 2), LEASE, Some(1))
            .expect("answered")
            .is_none()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn packet_outcomes_and_required_permissions_preserve_the_operations() {
    let claim = Claim::asked(XmipJourneyId::new(1), "node", 2);
    for instance in [None, Some(1)] {
        let request = Request::ClaimRead(QUEUE, 0, claim.clone(), 30, instance);
        assert_eq!(
            Request::from_bytes(&request.bytes()).expect("request"),
            request
        );
        let operations: Vec<_> = request.operations().into_iter().flatten().collect();
        assert_eq!(operations[0], ("write", "claim"));
        assert_eq!(operations[1], ("read", "read_claimed"));
        assert_eq!(
            operations.get(2).copied(),
            instance.map(|_| ("read", "read_instance_for"))
        );
        let rules = [
            identity::authorize::plane::Rule::new("write", "claim", 1),
            identity::authorize::plane::Rule::new("read", "read_claimed", 1),
            identity::authorize::plane::Rule::new("read", "read_instance_for", 1),
        ];
        for policy in [&rules[..1], &rules[..2], &rules[..]] {
            let admitted = operations.iter().all(|&operation| {
                identity::authorize::plane::admit(Some("node"), 1, operation, policy).is_ok()
            });
            assert_eq!(admitted, policy.len() >= operations.len());
        }
    }
    for work in [
        Ok(ReadWork {
            claimed: Claimed::default(),
            instance: None,
        }),
        Err(ReadWorkError::Unanswered("unavailable".into())),
        Err(ReadWorkError::Panicked("panicked".into())),
    ] {
        let answer = Answer::Taken(Some(Box::new(Taken {
            claim: claim.clone(),
            work,
        })));
        let bytes = answer.bytes();
        assert_eq!(Answer::from_bytes(&bytes).expect("answer"), answer);
        for cut in 0..bytes.len() {
            assert!(Answer::from_bytes(&bytes[..cut]).is_err());
        }
    }
}
