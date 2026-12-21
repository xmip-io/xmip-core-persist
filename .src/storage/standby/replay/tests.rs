//! Replay the exact bytes accepted by the engine, including index changes.
use std::sync::Arc;

use super::Replay;
use crate::fixture::{Hooked, Hooks, Memory};
use crate::storage::standby::{Behind, Copied, Copies, Shipped, shipped};
use crate::{EncryptedStore, Engine};
use codec::form::Form;
use secret::{Held, KekName};

#[test]
fn two_standbys_share_the_sealed_batch_until_the_last_reader_finishes() {
    let copies = Arc::new(Copies::new(1, [1; 3], 512));
    let engine: Arc<dyn Engine> = Arc::new(Copied::new(Memory::default(), 0, Arc::clone(&copies)));
    let keys = Held::new(secret::fixture::Memory::default());
    let name = KekName::new("runtime").expect("name");
    let store = EncryptedStore::open(engine, &keys, &name).expect("open");
    let records = [
        ("message", vec![1], Some(vec![7; 4096])),
        ("claim", vec![2], None),
    ];
    let entries = [(vec![3], Some(7)), (vec![4], None)];
    store
        .apply_indexed_deferred(&records, &entries)
        .expect("accepted");
    assert_eq!(copies.replay(0, 1, 0).expect("before sync").len(), 0);
    store.sync().expect("durable");

    let first = copies.replay(0, 1, 0).expect("one oversized write");
    let second = copies.replay(0, 1, 1).expect("second standby");
    assert_eq!(first.len(), 1);
    let (Replay::Packed(a), Replay::Packed(b)) = (&first[0].1, &second[0].1) else {
        panic!("sealed writes must keep their original buffers");
    };
    assert!(Arc::ptr_eq(a, b));
    let stored = copies.since(0, 1, 0).expect("public rows");
    assert_eq!(stored[0].1.len(), 4);
    for (key, value) in stored[0].1.iter() {
        assert_eq!(store.engine().read(key).expect("read"), *value);
    }
    assert_eq!(store.get("message", &[1]).expect("opened"), records[0].2);
    drop(first);
    store
        .apply(&[("message", vec![5], Some(vec![9]))])
        .expect("evict");
    assert!(matches!(copies.replay(0, 1, 1), Err(Behind::Past)));
    let mut bytes = Vec::new();
    shipped::write_copy(&mut bytes, 0, 1, None, second[0].1.range(0..4));
    assert_eq!(
        Shipped::from_bytes(&bytes).expect("wire"),
        Shipped::Copy(0, 1, stored[0].1.to_vec())
    );
}

#[test]
fn failed_engine_writes_and_failed_syncs_never_advance_replay() {
    let hooks = Arc::new(Hooks::default());
    let copies = Arc::new(Copies::new(1, [1; 3], 4096));
    let engine = Copied::new(
        Hooked::new(Memory::default(), &hooks),
        0,
        Arc::clone(&copies),
    );
    let keys = Held::new(secret::fixture::Memory::default());
    let name = KekName::new("runtime").expect("name");
    let store = EncryptedStore::open(engine, &keys, &name).expect("open");
    let changes = [("message", vec![1], Some(vec![7]))];
    hooks.fail_writes(true);
    assert!(store.apply(&changes).is_err());
    assert_eq!(copies.next(), [1; 3]);
    hooks.fail_writes(false);
    store.apply_deferred(&changes).expect("deferred");
    hooks.fail_syncs(true);
    assert!(store.sync().is_err());
    assert_eq!(copies.since(0, 1, 1000).expect("no durable write").len(), 0);
}

#[test]
fn a_large_write_waits_for_its_own_turn_without_skipping_the_next_number() {
    let copies = Arc::new(Copies::new(1, [70; 3], 4096));
    let engine = Copied::new(Memory::default(), 0, Arc::clone(&copies));
    engine.write(b"a", b"one").expect("small");
    engine.write(b"b", &[3; 1024]).expect("large");
    engine.write(b"c", b"two").expect("last");
    for from in 70..73 {
        let group = copies.replay(0, from, 32).expect("replay");
        assert_eq!(group.len(), 1);
        assert_eq!(group[0].0, from);
    }
}
