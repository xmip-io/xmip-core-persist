//! What waits for the standby's receipt where a witness governs the pair:
//! the sync that makes a write durable, and never the write itself.

use std::sync::mpsc;

use super::super::copied::Copied;
use super::*;
use crate::fixture::Memory;
use crate::storage::authority::Authority;
use crate::storage::client::{PASS_OVER, TIMEOUT};
use crate::{BorrowedChange, Engine};

const EPOCH: u64 = 3;

/// The copies of a primary in [`EPOCH`], its witness's grant long, its
/// standby holding every write before each database's first.
fn witnessed() -> Arc<Copies> {
    let authority = Authority::new();
    let address = "127.0.0.1:1".to_string();
    let client = StorageClient::new(
        std::slice::from_ref(&address),
        &authority.issue(&authority),
        TIMEOUT,
        PASS_OVER,
    )
    .expect("a client, asked nothing here");
    let clock: Arc<dyn Clock> = Arc::new(xcore::SystemClock);
    let until = clock
        .monotonic_nanos()
        .saturating_add(nanos(Duration::from_secs(600)));
    let grant = Claim::asked(XmipJourneyId::new(1), "storage/1", 1);
    let copies = Arc::new(Copies::new(5, [1; DATABASES], 1 << 20));
    let witness = Witness {
        client,
        clock,
        set: 1,
        address,
        state: Mutex::new(State {
            grant: Some((grant, until)),
            replica: Some((EPOCH, [1; DATABASES])),
            active: Some(EPOCH),
            ..State::default()
        }),
        moved: Condvar::new(),
    };
    assert!(copies.witness.set(witness).is_ok(), "one witness");
    copies
}

const CHANGE: [BorrowedChange<'static>; 1] = [(b"a", Some(b"1"))];

#[test]
fn a_write_ahead_of_its_sync_waits_for_no_standby_and_its_sync_does() {
    let copies = witnessed();
    let witness = copies.witness.get().expect("a witness");
    let engine = Arc::new(Copied::new(Memory::default(), 0, Arc::clone(&copies)));

    // The standby confirms nothing: a write that waited would not return.
    engine.apply_deferred(&CHANGE).expect("written");
    engine.apply_deferred(&CHANGE).expect("and the next");
    assert_eq!(engine.read(b"a").expect("read"), Some(b"1".to_vec()));

    let (told, synced) = mpsc::channel();
    let syncing = Arc::clone(&engine);
    let sync = std::thread::spawn(move || told.send(syncing.sync()));
    // Handed on once this disk has it, and still not durable.
    while copies.since(0, 1, usize::MAX).expect("kept").len() < 2 {
        copies.wait(copies.count(), Duration::from_millis(10));
    }
    witness.confirmed(EPOCH, [2, 1, 1]);
    assert!(synced.try_recv().is_err(), "the second is not received yet");
    witness.confirmed(EPOCH, [3, 1, 1]);
    synced.recv().expect("told").expect("durable on both");
    sync.join().expect("ended").expect("heard");
}

#[test]
fn a_sync_no_standby_received_is_unconfirmed_once_the_writer_is_fenced() {
    let copies = witnessed();
    let witness = copies.witness.get().expect("a witness");
    let engine = Copied::new(Memory::default(), 0, Arc::clone(&copies));
    engine.apply_deferred(&CHANGE).expect("written");
    witness.fence();
    assert!(matches!(
        engine.sync(),
        Err(PersistError::Unconfirmed { .. })
    ));
    assert!(engine.apply_deferred(&CHANGE).is_err(), "no write more");
}
