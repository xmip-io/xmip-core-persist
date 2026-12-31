use super::*;

#[test]
fn the_first_listed_alone_is_not_promoted_until_every_one_listed_answers() {
    let authority = Authority::new();
    let (mut bound, listed) = listeners(2);
    let second_listener = bound.pop().expect("two");
    let first_listener = bound.pop().expect("one");
    // The second is not listening yet: it does not answer.
    drop(second_listener);
    let (first, second) = (Own::new(), Own::new());
    let (one, one_server) = served(&first, (first_listener, &listed), &authority);
    one.start(timings().silence).expect("started");
    std::thread::sleep(timings().silence * 3);
    assert!(one.is_finding(), "{}", one.said());
    assert_eq!(one.standing().epoch, 0, "nothing promoted");

    let listener = TcpListener::bind(&listed[1]).expect("bound");
    let (two, two_server) = started(&second, (listener, &listed), &authority);
    assert!(
        until(Duration::from_secs(5), || one.is_primary()),
        "{}",
        one.said()
    );
    assert!(
        until(Duration::from_secs(5), || !two.is_finding()),
        "{}",
        two.said()
    );
    assert!(!two.is_primary(), "{}", two.said());
    two.stop();
    two_server.stop();
    one.stop();
    one_server.stop();
}

#[test]
fn a_standby_waits_for_the_returning_writer_and_copies_its_recovered_ledger() {
    let authority = Authority::new();
    let (bound, listed) = listeners(2);
    let (first, second) = (Own::new(), Own::new());
    let first_address = listed[0].clone();
    let [(one, one_server), (two, two_server)] =
        both_started([&first, &second], (bound, &listed), &authority);
    assert!(one.is_primary(), "{}", one.said());
    assert!(!two.is_primary(), "{}", two.said());

    let client = client(&listed, &authority);
    // Publish before the failure. Once the standby has caught up, it must
    // recover both the children and the parent's original ordered decision.
    let parent = xcore::XmipMessageId::new(900);
    let parts = vec![
        crate::fixture::crowd::publication(701..702),
        crate::fixture::crowd::publication(601..602),
    ];
    client
        .publish_batch(parent, parts.clone())
        .expect("published");
    let published = one.standing().next;
    assert!(until(Duration::from_secs(5), || two.standing().next >= published));
    for number in 0..50 {
        client
            .write_journey(&journey(number, b"before"))
            .expect("written");
    }
    // A Message held mid-way when the primary stops (the owner, 2026-10-27:
    // a fencing token, a number that grows with each holder).
    let held = journey(7, b"").journey;
    let lease = Duration::from_millis(50);
    let before = client
        .claim(
            held,
            &configure::fixture::test_cluster().node_scope(0),
            1,
            lease,
        )
        .expect("asked")
        .expect("taken");
    let epoch = one.standing().epoch;
    killed((one, one_server));

    // No witness: the primary gone without a word is waited for, never
    // replaced; one stopped in order hands over (`succession`).
    assert!(
        until(Duration::from_secs(5), || two.is_finding()),
        "{}",
        two.said()
    );
    std::thread::sleep(timings().silence * 3);
    assert!(!two.is_primary(), "{}", two.said());
    assert_eq!(two.standing().epoch, epoch, "nothing promoted");
    assert!(
        client.read_journey(journey(1, b"").journey).is_err(),
        "no primary answers"
    );

    // The writer's disk returns. A killed writer has no saved follower
    // positions, but the standby can be missing its final writes.
    let listener = TcpListener::bind(&first_address).expect("bound again");
    let (again, again_server) = started(&first, (listener, &listed), &authority);
    assert!(
        until(Duration::from_secs(5), || again.is_primary()),
        "{}",
        again.said()
    );
    assert_eq!(again.standing().epoch, epoch + 1);
    assert!(
        until(Duration::from_secs(5), || {
            let writer = again.standing();
            let follower = two.standing();
            follower.bootstrap.is_ready()
                && follower.history == writer.history
                && follower.next == writer.next
        }),
        "{} / {}",
        two.said(),
        again.said()
    );
    assert!(!two.is_primary(), "{}", two.said());
    let mut reversed = parts.clone();
    reversed.reverse();
    assert!(client.publish_batch(parent, reversed).is_err());
    client.publish_batch(parent, parts).expect("same decision");
    let held_again = client
        .read_held(crate::fixture::crowd::QUEUE, 0, 10)
        .expect("queue");
    let ids: Vec<_> = held_again
        .held
        .iter()
        .map(|h| h.hold.journey.value())
        .collect();
    assert_eq!(ids, [701, 601]);
    // Its lease lapsed while the primary was gone: three silences, far
    // longer than the lease, on the one clock both nodes read.
    assert!(
        timings().silence * 3 > lease * 2,
        "the lease lapsed meanwhile"
    );
    let after = client
        .claim(
            held,
            &configure::fixture::test_cluster().node_scope(1),
            2,
            lease,
        )
        .expect("asked")
        .expect("lapsed, taken over");
    assert_eq!(after.fence >> 32, two.standing().epoch, "the new epoch");
    assert!(
        after.fence > before.fence,
        "{} after {}: the new epoch's fence is above every fence before it",
        after.fence,
        before.fence
    );
    assert_eq!(
        client.renew(&[before], lease).expect("asked"),
        [],
        "the old holder's claim is refused"
    );
    for number in 0..50 {
        let read = client
            .read_journey(journey(number, b"").journey)
            .expect("read");
        assert_eq!(read.map(|r| r.body), Some(b"before".to_vec()), "{number}");
    }
    client
        .write_journey(&journey(50, b"after"))
        .expect("carried on");
    let reached = client.reached();
    assert!(
        reached[0].1.as_ref().is_some_and(|r| r.answered),
        "{reached:?}"
    );
    again.stop();
    again_server.stop();
    assert!(
        until(Duration::from_secs(5), || two.is_primary()),
        "{}",
        two.said()
    );
    let last = client
        .read_journey(journey(50, b"").journey)
        .expect("read after handover");
    assert_eq!(last.map(|row| row.body), Some(b"after".to_vec()));
    two.stop();
    two_server.stop();
}
