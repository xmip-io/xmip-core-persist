//! Replay the exact bytes accepted by the engine, including index changes.
use std::sync::Arc;

use super::{Replay, Stored};
use crate::fixture::{Hooked, Hooks, Memory};
use crate::storage::standby::{Behind, Copied, Copies, Shipped, shipped};
use crate::{EncryptedStore, Engine};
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
    let (Stored::File(a), Stored::File(b)) = (&first[0].1, &second[0].1) else {
        panic!("the oversized write should use one shared file");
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
    let mut reader = b.reader();
    assert_eq!(
        shipped::receive(&mut reader).expect("wire"),
        Some(Shipped::Part(0, 1, 0, 4, stored[0].1[..1].to_vec()))
    );
    assert_eq!(
        shipped::receive(&mut reader).expect("tail"),
        Some(Shipped::Part(0, 1, 1, 4, stored[0].1[1..].to_vec()))
    );
    let weak = Arc::downgrade(b);
    drop(reader);
    drop(second);
    assert!(weak.upgrade().is_none());
}

#[test]
fn the_exact_budget_keeps_the_same_rows_in_memory() {
    let rows = Arc::from([(b"a".to_vec(), Some(b"one".to_vec()))]);
    let write = Replay::Rows(Arc::clone(&rows));
    let kept = Stored::retain(0, 1, write, 4, 4);
    let Stored::Memory(Replay::Rows(shared)) = kept else {
        panic!("a write that fits belongs in memory");
    };
    assert!(Arc::ptr_eq(&rows, &shared));
}

#[test]
fn an_oversized_write_replays_the_same_frames_for_independent_readers() {
    use std::io::Read as _;
    let rows = Arc::from([
        (b"a".to_vec(), Some(b"small".to_vec())),
        (b"b".to_vec(), Some(vec![7; 4 * 1024 * 1024 + 1])),
        (b"c".to_vec(), None),
    ]);
    let write = Replay::Rows(Arc::clone(&rows));
    let mut expected = Vec::new();
    let counts = super::super::ship::encode(&mut expected, 1, 42, &write).expect("frames");
    let Stored::File(file) = Stored::retain(1, 42, write.clone(), write.bytes(), 512) else {
        panic!("oversized write should use a file");
    };
    assert_eq!(file.frames, 3);
    assert_eq!(counts, (file.frames, file.bytes));
    let mut first = file.reader();
    let mut prefix = [0; 31];
    first.read_exact(&mut prefix).expect("prefix");
    assert_eq!(prefix, expected[..prefix.len()]);
    assert_eq!(file.rows().expect("second reader"), rows.as_ref());
    let mut rest = Vec::new();
    first.read_to_end(&mut rest).expect("remaining frames");
    assert_eq!(rest, expected[prefix.len()..]);
}

#[test]
fn refused_paged_write_never_installs_a_file_or_advances_history() {
    let hooks = Arc::new(Hooks::default());
    let copies = Arc::new(Copies::new(1, [1; 3], 512));
    let engine = Copied::new(
        Hooked::new(Memory::default(), &hooks),
        0,
        Arc::clone(&copies),
    );
    let keys = Held::new(secret::fixture::Memory::default());
    let name = KekName::new("runtime").expect("name");
    let store = EncryptedStore::open(engine, &keys, &name).expect("open");
    let changes = [
        ("message", vec![1], Some(vec![7; 4096])),
        ("message", vec![2], Some(vec![8])),
    ];
    hooks.fail_writes(true);
    assert!(store.apply(&changes).is_err());
    assert_eq!(copies.next(), [1; 3]);
    assert_eq!(copies.since(0, 1, 1).expect("no file").len(), 0);
    assert_eq!(store.get("message", &[1]).expect("read"), None);
    hooks.fail_writes(false);
    store.apply(&changes).expect("retry");
    assert_eq!(copies.next(), [2, 1, 1]);
    assert_eq!(copies.since(0, 1, 1).expect("one write")[0].1.len(), 2);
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

#[test]
fn copying_readers_hold_evicted_writes_independently_and_wait_for_sync() {
    let copies = Copies::new(1, [1; 3], 8);
    let (_, first) = copies.protect(0);
    let mut first = Some(first);
    let mut other = Some(copies.protect(0).1);
    let write = |n: u8, size: usize| {
        copies
            .written(
                (0, false),
                || Ok(true),
                || vec![(vec![n], Some(vec![n; size]))],
            )
            .expect("commit");
    };
    write(1, 6);
    write(2, 6);
    write(3, 32);
    write(4, 6);
    assert!(
        copies
            .shipping(0, 1, &mut first)
            .expect("deferred")
            .is_empty()
    );
    assert!(matches!(copies.replay(0, 1, 8), Ok(empty) if empty.is_empty()));
    copies.sync(0, &Memory::default()).expect("sync");
    assert!(matches!(copies.replay(0, 1, 8), Err(Behind::Past)));
    for cursor in [&mut first, &mut other] {
        let group = copies.shipping(0, 1, cursor).expect("first segment");
        let [(2, Stored::File(segment))] = &group[..] else {
            panic!("two evicted writes");
        };
        let mut reader = segment.reader();
        for n in 1..=2_u8 {
            assert_eq!(
                shipped::receive(&mut reader).expect("read"),
                Some(Shipped::Copy(
                    0,
                    u64::from(n),
                    vec![(vec![n], Some(vec![n; 6]))]
                ))
            );
        }
        let large = copies.shipping(0, 3, cursor).expect("oversized write");
        assert!(matches!(large.as_slice(), [(3, Stored::File(_))]));
        let tail = copies.shipping(0, 4, cursor).expect("live replay");
        assert!(matches!(tail.as_slice(), [(4, Stored::Memory(_))]));
        assert!(cursor.is_none());
    }
}

#[test]
fn a_new_history_invalidates_the_old_shipping_cursor() {
    let copies = Copies::new(1, [1; 3], 8);
    let mut guard = Some(copies.protect(0).1);
    copies.restart(2, [1; 3]);
    assert!(matches!(
        copies.shipping(0, 1, &mut guard),
        Err(Behind::Past)
    ));
}
