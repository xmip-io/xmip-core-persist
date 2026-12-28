use super::super::copied::Copied;
use super::super::position::positioned;
use super::*;
use crate::fixture::Memory;

#[test]
fn a_write_under_way_in_one_database_keeps_nobody_waiting_on_where_it_stands() {
    let copies = Copies::new(7, [1, 4, 9], 1 << 20);
    let under_way = copies.kept(2);
    assert_eq!(copies.standing(), [1, 4, 9]);
    let handed = copies.shipping(2, 9, &mut None).expect("none yet");
    assert!(handed.is_empty());
    drop(under_way);
    copies.restart(8, [2, 5, 10]);
    assert_eq!(copies.standing(), copies.next());
}

#[test]
fn writes_are_numbered_in_the_order_written_and_a_store_s_own_keys_stay_home() {
    let copies = Arc::new(Copies::new(7, [1, 1, 1], 1 << 20));
    let engine = Copied::new(Memory::default(), 0, Arc::clone(&copies));
    engine.write(b"a", b"1").expect("written");
    assert!(
        engine
            .write_new(&[OWN, b"key"].concat(), b"k")
            .expect("new")
    );
    assert!(!engine.write_new(b"a", b"2").expect("taken"));
    engine
        .apply_deferred(&[(b"b", Some(b"2"))])
        .expect("applied");
    engine.remove(b"a").expect("removed");

    let kept = copies.since(0, 1, usize::MAX).expect("kept");
    let numbers: Vec<u64> = kept.iter().map(|(number, _)| *number).collect();
    assert_eq!(numbers, [1, 2, 3]);
    assert_eq!(kept[2].1.as_ref(), [(b"a".to_vec(), None)]);
    assert_eq!(copies.next(), [4, 1, 1]);
    assert_eq!(copies.since(0, 4, usize::MAX), Ok(Vec::new()));
}

#[test]
fn no_write_is_handed_to_a_standby_before_it_is_synced() {
    let hooks = Arc::new(crate::fixture::Hooks::default());
    let copies = Arc::new(Copies::new(5, [1, 1, 1], 1 << 20));
    let beneath = crate::fixture::Hooked::new(Memory::default(), &hooks);
    let engine = Copied::new(beneath, 0, Arc::clone(&copies));
    let numbers = |from| -> Vec<u64> {
        let kept = copies.since(0, from, usize::MAX).expect("kept");
        kept.iter().map(|(number, _)| *number).collect()
    };
    let change = |key: &'static [u8]| [(key, Some(b"v".as_slice()))];
    engine.apply_deferred(&change(b"a")).expect("written");
    engine.apply_deferred(&change(b"b")).expect("written");
    assert_eq!(numbers(1), [0_u64; 0], "nothing unsynced is handed on");
    hooks.fail_syncs(true);
    assert!(engine.sync().is_err(), "a sync that fails");
    assert_eq!(numbers(1), [0_u64; 0], "nor after a sync that failed");
    hooks.fail_syncs(false);
    let seen = copies.count();
    engine.sync().expect("synced");
    assert!(copies.count() > seen, "a standby's shipping is told");
    assert_eq!(numbers(1), [1, 2]);
    engine.apply_deferred(&change(b"c")).expect("written");
    assert_eq!(numbers(3), [0_u64; 0]);
    engine.write(b"d", b"v").expect("written, durable");
    assert_eq!(
        numbers(3),
        [3, 4],
        "a durable write syncs what is before it"
    );
}

#[test]
fn a_standby_takes_each_copy_in_order_with_its_position_and_refuses_a_gap() {
    let copies = Copies::new(9, [1, 1, 1], 1 << 20);
    let engine = Memory::default();
    let changes: Arc<[Change]> = vec![(b"a".to_vec(), Some(b"1".to_vec()))].into();
    copies
        .copied(&engine, (1, 1), Arc::clone(&changes))
        .expect("the first");
    assert!(copies.copied(&engine, (1, 3), changes).is_err(), "a gap");
    assert_eq!(engine.read(b"a").expect("read"), Some(b"1".to_vec()));
    assert_eq!(positioned(&engine).expect("read"), Some((9, 2)));
    assert_eq!(copies.next(), [1, 2, 1]);
}

#[test]
fn a_standby_too_far_behind_or_of_another_history_cannot_follow() {
    let copies = Arc::new(Copies::new(3, [1, 1, 1], 8));
    let engine = Copied::new(Memory::default(), 2, Arc::clone(&copies));
    for value in [b"aaaa", b"bbbb", b"cccc"] {
        engine.write(b"k", value).expect("written");
    }
    assert_eq!(copies.follows(3, [1, 1, 1]), Err(Behind::Past));
    assert_eq!(copies.follows(4, [1, 1, 4]), Err(Behind::Another));
    assert_eq!(copies.follows(3, [1, 1, 9]), Err(Behind::Another));
    assert_eq!(copies.follows(3, [1, 1, 3]), Ok(()));
    assert_eq!(copies.since(2, 1, 8), Err(Behind::Past));
}
