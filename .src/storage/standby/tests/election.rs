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
