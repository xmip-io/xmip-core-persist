use super::*;
use crate::storage::{DAY, InstanceLife, InstanceRecord, InstanceWrite, LifeState, Turn};

fn turn(node: &Node, journey: u128, instance: u128, over: u64, state: LifeState) -> Turn {
    node.publish(holding(7, journey)).expect("published");
    Turn {
        audit: Vec::new(),
        hand_on: leaving(node, 7, journey, b"lifecycle"),
        instances: vec![InstanceWrite {
            record: InstanceRecord {
                instance,
                work_process: "Orders".to_string(),
                turns: over + 1,
                ended: matches!(state, LifeState::Completed | LifeState::Dismissed),
                body: b"opaque Work Process state".to_vec(),
                updated_unix_nanos: 0,
            },
            over,
            life: Some(InstanceLife {
                definition: 99,
                state,
                started: DAY + 100,
                stopped: matches!(state, LifeState::Completed | LifeState::Dismissed)
                    .then_some(DAY + 600),
            }),
        }],
        keys: Vec::new(),
        unkeyed: Vec::new(),
    }
}

#[test]
fn a_full_population_survives_windows_waits_suspension_retries_and_detail_cleanup() {
    let (node, clock) = node();
    clock.pass(Duration::from_nanos(DAY + 600));
    for id in 1..=25 {
        assert!(
            node.turn(&turn(&node, id, id, 0, LifeState::Waiting))
                .expect("waiting")
        );
    }
    let population = || {
        node.read_process_population(99, Some(1))
            .expect("read")
            .expect("known")
    };
    assert!(population().complete);
    assert_eq!(population().waiting, 25, "not the newest twenty rows");
    let mut completed = turn(&node, 100, 1, 1, LifeState::Completed);
    completed.instances[0].life.as_mut().expect("facts").stopped = Some(99 * DAY);
    assert!(node.turn(&completed).expect("completed"));
    assert!(!node.turn(&completed).expect("duplicate refused"));
    let read = population();
    assert_eq!(read.waiting, 24);
    assert_eq!(read.completed.count, 1);
    assert_eq!(read.completed.duration_nanos, 500);
    assert_eq!(
        read.days[0].0, 1,
        "Storage's completion stamp, not the caller's clock"
    );
    assert_eq!(read.days, vec![(1, read.completed.clone())]);

    assert!(
        node.turn(&turn(&node, 101, 2, 1, LifeState::Suspended))
            .expect("suspended")
    );
    assert_eq!(population().suspended, 1);
    assert_eq!(population().waiting, 23);
    assert!(
        node.turn(&turn(&node, 102, 2, 2, LifeState::Dismissed))
            .expect("dismissed")
    );
    assert_eq!(population().suspended, 0);
    assert_eq!(population().dismissed, 1);
    assert_eq!(
        population().completed.count,
        1,
        "dismissal is not completion"
    );

    node.runtime
        .remove(crate::storage::instance::INSTANCE, &1_u128.to_be_bytes())
        .expect("detailed Instance cleaned up");
    assert!(node.read_instance(1).expect("read").is_none());
    assert_eq!(
        population().completed.count,
        1,
        "completion history remains"
    );
    assert!(
        node.runtime
            .get(crate::storage::lifecycle::kept::LIFE, &1_u128.to_be_bytes())
            .expect("compact facts")
            .is_some()
    );
    assert!(
        node.read_process_population(100, None)
            .expect("other definition")
            .is_none()
    );
}

#[test]
fn the_summary_commits_once_with_the_turn_in_both_wire_forms() {
    use crate::storage::wire::Request;
    use codec::form::Form;
    let cluster = configure::fixture::test_cluster();
    let scope = cluster.node_scope(0);
    let elsewhere = scope.replacen(&cluster.name, &cluster.other(), 1);
    for inline in [false, true] {
        let (node, _) = node();
        let mut work = turn(&node, 31, 41, 0, LifeState::Waiting);
        let wire = |work: &Turn| {
            if inline {
                Request::TurnInline(Box::new(work.clone()), Vec::new()).bytes()
            } else {
                Request::Turn(Box::new(work.clone())).bytes()
            }
        };
        let plain = wire(&work);
        assert_eq!(plain[0], if inline { 62 } else { 31 });
        assert_eq!(Request::from_bytes(&plain).expect("legacy").bytes(), plain);
        work.audit = vec![holding(7, 42).audit, holding(7, 43).audit];
        let location = &scope;
        for entry in &mut work.audit {
            entry.facts.location = Some(location.clone());
        }
        let request = wire(&work);
        assert_eq!(request[0], if inline { 69 } else { 68 });
        assert!(Request::from_bytes(&request[..request.len() - 1]).is_err());
        let decoded = Request::from_bytes(&request).expect("summaries");
        let (received, chunks) = match decoded {
            Request::Turn(one) => (one, None),
            Request::TurnInline(one, records) => (one, Some(records)),
            _ => panic!("a turn"),
        };
        assert_eq!(*received, work);
        assert!(
            node.commit_turn(received, chunks.clone())
                .expect("accepted")
        );
        work.audit = vec![holding(7, 44).audit];
        assert!(!node.commit_turn(Box::new(work), chunks).expect("stale"));
        // One original publication, two summaries, no record for the retry.
        assert_eq!(node.keep_audit(8, 4096).expect("kept"), 3);
        assert_eq!(node.keep_audit(8, 4096).expect("retry"), 0);
        let read = |id| {
            node.turn_summary(location, id)
                .expect("output")
                .map(|row| u128::from_be_bytes(*row.first_chunk().expect("id")))
        };
        assert!(
            node.turn_summary(&elsewhere, None)
                .expect("another cluster")
                .is_none()
        );
        assert_eq!(read(None), Some(42));
        assert_eq!(read(Some(43)), Some(42));
        assert_eq!(read(Some(42)), Some(43));
        assert_eq!(read(Some(42)), Some(43));
        assert_eq!(read(Some(43)), None);
        for id in [42, 43, 44] {
            let got = node.read_kept_audit(AuditId::new(id)).expect("read");
            assert_eq!(got.is_some(), id != 44);
        }
    }
}

#[test]
fn invalid_lifecycle_facts_commit_neither_the_instance_nor_its_population() {
    let (node, _) = node();
    let mut invalid = turn(&node, 1, 1, 0, LifeState::Completed);
    invalid.instances[0].record.ended = false;
    assert!(node.turn(&invalid).is_err());
    assert!(node.read_instance(1).expect("read").is_none());
    assert!(
        node.read_process_population(99, None)
            .expect("read")
            .is_none()
    );
    invalid.instances[0].record.ended = true;
    assert!(
        node.turn(&invalid)
            .expect("claim retained for a corrected write")
    );
    assert_eq!(
        node.read_process_population(99, None)
            .expect("read")
            .expect("population")
            .completed
            .count,
        1
    );
}

#[test]
fn old_instances_are_not_presented_as_a_complete_population() {
    let (node, _) = node();
    let mut old = turn(&node, 1, 1, 0, LifeState::Waiting);
    old.instances[0].life = None;
    assert!(node.turn(&old).expect("old node wrote"));
    assert!(
        node.turn(&turn(&node, 2, 2, 0, LifeState::Waiting))
            .expect("new capture")
    );
    let read = node
        .read_process_population(99, None)
        .expect("read")
        .expect("captured");
    assert!(!read.complete, "one legacy Instance is not described");
    assert_eq!(read.waiting, 1, "partial is explicitly marked");
    let before = node.read_instance(1).expect("read").expect("retained");
    let life = old.instances[0].record.clone();
    let indexed = crate::storage::LifeIndex {
        instance: 1,
        over: life.turns,
        life: InstanceLife {
            definition: 99,
            state: LifeState::Waiting,
            started: DAY + 100,
            stopped: None,
        },
    };
    let mut stale = indexed.clone();
    stale.over = 9;
    assert!(
        !node
            .index_process_life(&[stale], None)
            .expect("stale refused")
    );
    assert!(
        node.index_process_life(std::slice::from_ref(&indexed), None)
            .expect("indexed")
    );
    assert!(
        node.index_process_life(&[indexed], Some(99))
            .expect("idempotent and sealed")
    );
    let read = node
        .read_process_population(99, None)
        .expect("read")
        .expect("population");
    assert!(read.complete);
    assert!(
        !read.history_complete,
        "already deleted older history cannot be reconstructed"
    );
    assert_eq!(read.waiting, 2);
    assert_eq!(
        node.read_instance(1).expect("read"),
        Some(before),
        "business state unchanged"
    );
}

#[test]
fn totals_and_calendar_buckets_are_read_from_one_database_view() {
    let (node, _) = node();
    let node = Arc::new(node);
    let writing = Arc::clone(&node);
    let writer = std::thread::spawn(move || {
        for id in 1..=50 {
            assert!(
                writing
                    .turn(&turn(&writing, id, id, 0, LifeState::Completed))
                    .expect("completed")
            );
        }
    });
    while !writer.is_finished() {
        if let Some(population) = node
            .read_process_population(99, Some(1))
            .expect("consistent read")
        {
            assert_eq!(
                population.completed.count,
                population
                    .days
                    .iter()
                    .map(|(_, day)| day.count)
                    .sum::<u64>()
            );
        }
        std::thread::yield_now();
    }
    writer.join().expect("writer");
    assert_eq!(
        node.read_process_population(99, None)
            .expect("read")
            .expect("population")
            .completed
            .count,
        50
    );
}
