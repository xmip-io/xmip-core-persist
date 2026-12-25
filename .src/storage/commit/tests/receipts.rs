//! Admission, recovery and expiry share the durable writer.
use super::*;
use crate::storage::ReceiptPolicy;
use xcore::clock::Stepped;

fn ask(source: u8, id: u128) -> Op {
    let mut publication = crate::fixture::crowd::publication(1..2);
    publication.message.message = xcore::MessageId::new(id);
    Op::PublishSource([source; 32], [1; 32], None, Box::new(publication.into()))
}

#[test]
fn full_survives_restart_without_expiry_and_still_recognizes_replays() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let clock = Arc::new(Stepped::at(1_000));
    let open = || {
        let (writer, _) = writer_at(&memory, &hooks, &keys, Arc::clone(&clock) as Arc<dyn Clock>);
        writer
            .receipts
            .set(ReceiptPolicy {
                limit: 1,
                window: None,
            })
            .expect("policy");
        writer
    };
    let first = open();
    assert!(matches!(first.submit(ask(1, 1)), Ok(Done::Claims(_))));
    drop(first);
    clock.pass(Duration::from_hours(8760));
    let again = open();
    again.submit(Op::Maintenance).expect("maintenance");
    assert!(
        again
            .submit(ask(2, 2))
            .is_err_and(|e| e.to_string().contains("receipt limit"))
    );
    assert!(matches!(again.submit(ask(1, 3)), Ok(Done::Written)));
    assert!(again.submit(ask(2, 4)).is_err());
}

#[test]
fn only_an_explicit_window_recycles_a_slot_at_its_boundary() {
    let (memory, hooks, keys) = (Arc::default(), Arc::default(), keys());
    let clock = Arc::new(Stepped::at(1_000));
    let open = || {
        let (writer, _) = writer_at(&memory, &hooks, &keys, Arc::clone(&clock) as Arc<dyn Clock>);
        writer
            .receipts
            .set(ReceiptPolicy {
                limit: 1,
                window: Some(Duration::from_secs(60)),
            })
            .expect("policy");
        writer
    };
    let first = open();
    first.submit(ask(1, 1)).expect("first");
    drop(first);
    let again = open();
    clock.pass(Duration::from_secs(59));
    assert!(again.submit(ask(2, 2)).is_err());
    assert!(matches!(again.submit(ask(1, 3)), Ok(Done::Written)));
    clock.pass(Duration::from_secs(1));
    assert!(matches!(again.submit(ask(2, 4)), Ok(Done::Claims(_))));
    assert!(again.submit(ask(1, 5)).is_err());
    assert!(matches!(again.submit(ask(2, 6)), Ok(Done::Written)));
}

#[test]
fn an_incomplete_seal_consumes_no_slot_and_racing_sources_share_the_limit() {
    let (writer, _) = writer(&Arc::default(), &Arc::default(), &keys());
    writer
        .receipts
        .set(ReceiptPolicy {
            limit: 1,
            window: None,
        })
        .expect("policy");
    let incomplete = crate::storage::SourceWrite::Seal(xcore::MessageId::new(1), 2);
    assert!(
        writer
            .submit(Op::PublishSource(
                [0; 32],
                [1; 32],
                None,
                Box::new(incomplete)
            ))
            .is_err()
    );
    let ready = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        let contenders: Vec<_> = (1_u8..=8)
            .map(|id| {
                let ready = &ready;
                let writer = &writer;
                scope.spawn(move || {
                    ready.wait();
                    match writer.submit(ask(id, u128::from(id))) {
                        Ok(Done::Claims(_)) => Some(id),
                        Err(why) if why.to_string().contains("receipt limit") => None,
                        _ => panic!("unexpected admission result"),
                    }
                })
            })
            .collect();
        let admitted: Vec<_> = contenders
            .into_iter()
            .filter_map(|task| task.join().expect("receiver"))
            .collect();
        assert_eq!(admitted.len(), 1);
        assert!(matches!(
            writer.submit(ask(admitted[0], 10)),
            Ok(Done::Written)
        ));
    });
}
