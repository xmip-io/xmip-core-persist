//! A standby serves no operation: asked one, it says it is a standby and
//! whose, while its node's own work reaches its primary over the wire.

use super::*;
use crate::storage::Waiter;

/// A client of `listed` waiting on a thread of its own for one to serve:
/// what stops it, and what it came to.
fn waiting(
    listed: &[String],
    authority: &Authority,
) -> (
    Arc<Waiter>,
    std::sync::mpsc::Receiver<Result<(), crate::PersistError>>,
) {
    let waiter = Arc::new(Waiter::new());
    let (client, own) = (client(listed, authority), Arc::clone(&waiter));
    let (tell, told) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        tell.send(client.serving(Duration::from_secs(60), &own))
            .expect("heard");
    });
    (waiter, told)
}

#[test]
fn a_wait_for_storage_to_serve_is_answered_by_the_standby_as_it_is_promoted() {
    let authority = Authority::new();
    let (bound, listed) = listeners(2);
    let (first, second) = (Own::new(), Own::new());
    let [(one, one_server), (two, two_server)] =
        both_started([&first, &second], (bound, &listed), &authority);
    assert!(until(Duration::from_secs(5), || following(&two)));
    // One serves: said at once. The standby alone: held.
    let (_, both) = waiting(&listed, &authority);
    let heard = both.recv_timeout(Duration::from_secs(5)).expect("at once");
    assert!(heard.is_ok(), "{heard:?}");
    let (stopped, ended) = waiting(&listed[1..], &authority);
    let (_, promoted) = waiting(&listed[1..], &authority);
    // What the first asking left with the standby is ended there.
    assert!(until(Duration::from_secs(5), || two_server.waits_held() == 2));
    assert!(promoted.try_recv().is_err(), "a standby serves nobody");
    // Stopped, it ends at once and is no answer.
    stopped.stop();
    let heard = ended.recv_timeout(Duration::from_secs(5)).expect("ended");
    assert!(heard.is_err(), "{heard:?}");
    assert!(until(Duration::from_secs(5), || two_server.waits_held() == 1));
    one.stop();
    one_server.stop();
    let heard = promoted.recv_timeout(Duration::from_secs(5)).expect("told");
    assert!(heard.is_ok() && two.is_primary(), "{heard:?}");
    two.stop();
    two_server.stop();
}

#[test]
fn a_standby_serves_no_operation_and_says_whose_standby_it_is() {
    let authority = Authority::new();
    let (bound, listed) = listeners(2);
    let (first, second) = (Own::new(), Own::new());
    let [(one, one_server), (two, two_server)] =
        both_started([&first, &second], (bound, &listed), &authority);
    let refused = two.served().read_journey(journey(1, b"").journey);
    let Err(crate::PersistError::Standby { reason }) = refused else {
        panic!("{refused:?}");
    };
    assert!(reason.contains(&listed[0]), "{reason}");
    assert!(
        two.reaching()
            .write_journey(&journey(1, b"own work"))
            .is_ok()
    );
    assert!(
        one.served()
            .read_journey(journey(1, b"").journey)
            .expect("read")
            .is_some(),
        "a standby's own work reaches its primary"
    );
    two.stop();
    two_server.stop();
    one.stop();
    one_server.stop();
}
