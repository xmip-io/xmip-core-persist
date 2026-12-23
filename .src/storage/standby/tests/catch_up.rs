//! Force replay eviction between two pages of a real replicated database.
use super::interrupted::{FIRST, LATER, change, copied};
use super::*;
use crate::borrowed;
use crate::storage::standby::Copied;

#[test]
fn a_whole_copy_survives_more_concurrent_writes_than_fit_in_memory() {
    let authority = Authority::new();
    let (bound, listed) = listeners(2);
    let paged = Arc::new(Hooks::default());
    let mut first = Own::new();
    first.engines[0] = Arc::new(Hooked::new(Memory::default(), &paged));
    let [(primary, server), (old, old_server)] =
        both_started([&first, &Own::new()], (bound, &listed), &authority);
    assert!(primary.is_primary());
    old.stop();
    old_server.stop();

    let writer = Arc::new(Copied::new(
        Arc::clone(&first.engines[0]),
        0,
        Arc::clone(&primary.copies),
    ));
    let mut entries = vec![change(FIRST, b"before"), change(LATER, b"before")];
    for index in 0..300_u16 {
        let [high, low] = index.to_be_bytes();
        entries.push(change(&[0x10, high, low], b"filler"));
    }
    writer.apply(&borrowed(&entries)).expect("fill two pages");
    let start = primary.copies.next()[0];
    paged.between_pages(move || {
        for number in 0..96_u8 {
            let value = vec![number; 64 * 1024];
            writer
                .apply(&[(FIRST, Some(&value)), (LATER, Some(&value))])
                .expect("write");
        }
    });
    let second = Own::new();
    let (late, late_server) = again(&second, (&listed, 1), &authority);
    assert!(
        until(Duration::from_secs(5), || {
            late.bootstrap() == Bootstrap::Ready
                && late.standing().next == primary.standing().next
                && primary.copies.next()[0] == start + 96
        }),
        "{}",
        late.said()
    );
    assert_eq!(
        copied(first.engines[0].as_ref()),
        copied(second.engines[0].as_ref())
    );
    assert!(
        matches!(primary.followers().as_slice(), [only] if only.writes >= 96),
        "the first copy must replay the writes instead of starting over: {:?}",
        primary.followers()
    );
    late.stop();
    late_server.stop();
    primary.stop();
    server.stop();
}

#[test]
fn an_evicted_standby_receives_only_changed_values_and_drops_deleted_keys() {
    let authority = Authority::new();
    let (bound, listed) = listeners(2);
    let (first, second) = (Own::new(), Own::new());
    let [(primary, server), (old, old_server)] = settled(
        [&first, &second],
        (bound, &listed),
        (&authority, peer_timings()),
        24,
    );
    let writer = Copied::new(
        Arc::clone(&first.engines[0]),
        0,
        Arc::clone(&primary.copies),
    );
    let stable = vec![37; 512 * 1024];
    writer
        .apply(&[
            (b"stable", Some(&stable)),
            (b"changed", Some(b"old")),
            (b"deleted", Some(b"old")),
            (&[255; 64], Some(b"tail")),
        ])
        .expect("seed");
    assert!(until(Duration::from_secs(5), || old.standing().next
        == primary.standing().next));
    let before = primary.followers()[0].clone();
    let last = old.standing();
    old.stop();
    old_server.stop();
    // Force the gap beyond the retained window, including overwritten data.
    for number in 0..4 {
        writer
            .write(b"changed", &vec![number; 600 * 1024])
            .expect("evict");
    }
    writer
        .apply(&[
            (b"changed", Some(b"new")),
            (b"added", Some(b"created")),
            (b"deleted", None),
            (&[255; 64], None),
        ])
        .expect("latest state");
    assert!(primary.copies.follows(last.history, last.next).is_err());
    let (late, late_server) = again(&second, (&listed, 1), &authority);
    assert!(
        until(Duration::from_secs(10), || {
            following(&late) && late.standing().next == primary.standing().next
        }),
        "{}",
        late.said()
    );
    let after = primary.followers()[0].clone();
    assert_eq!(after.entries - before.entries, 2, "{after:?}");
    assert!(after.bytes - before.bytes < stable.len() as u64);
    for (source, replica) in first.engines.iter().zip(&second.engines) {
        assert_eq!(copied(source.as_ref()), copied(replica.as_ref()));
    }
    late.stop();
    late_server.stop();
    primary.stop();
    server.stop();
}

#[test]
fn an_interrupted_comparison_cannot_promote_and_replays_a_concurrent_write() {
    use crate::storage::standby::bootstrap::kept;
    let authority = Authority::new();
    let (bound, listed) = listeners(2);
    let source = Arc::new(Hooks::default());
    let replica = Arc::new(Hooks::default());
    let (mut first, mut second) = (Own::new(), Own::new());
    first.engines[0] = Arc::new(Hooked::new(Memory::default(), &source));
    second.engines[0] = Arc::new(Hooked::new(Memory::default(), &replica));
    let [(primary, server), (old, old_server)] = settled(
        [&first, &second],
        (bound, &listed),
        (&authority, peer_timings()),
        8,
    );
    old.stop();
    old_server.stop();
    let writer = Arc::new(Copied::new(
        Arc::clone(&first.engines[0]),
        0,
        Arc::clone(&primary.copies),
    ));
    for number in 0..4 {
        writer
            .write(FIRST, &vec![number; 600 * 1024])
            .expect("evict");
    }
    writer
        .apply(&[(FIRST, Some(b"first")), (LATER, Some(b"later"))])
        .expect("edit");
    replica.refuse_deferred(Some(change(LATER, b"later")));
    let (partial, partial_server) = again(&second, (&listed, 1), &authority);
    assert!(
        until(Duration::from_secs(5), || {
            partial.bootstrap() == Bootstrap::Copying
                && second.engines[0].read(FIRST).expect("read").as_deref() == Some(b"first")
        }),
        "{}",
        partial.said()
    );
    assert!(!partial.is_primary());
    partial.stop();
    partial_server.stop();
    assert_eq!(
        kept(second.engines[0].as_ref()).expect("marker"),
        Bootstrap::Copying
    );
    replica.refuse_deferred(None);
    let next = primary.standing().next[0];
    source.between_pages(move || {
        writer
            .apply(&[(FIRST, Some(b"latest")), (LATER, Some(b"latest"))])
            .expect("update across compared ranges");
    });
    let (back, back_server) = again(&second, (&listed, 1), &authority);
    assert!(
        until(Duration::from_secs(10), || {
            following(&back)
                && primary.standing().next[0] > next
                && back.standing().next == primary.standing().next
        }),
        "{}",
        back.said()
    );
    assert!(!back.is_primary());
    assert_eq!(
        copied(first.engines[0].as_ref()),
        copied(second.engines[0].as_ref())
    );
    back.stop();
    back_server.stop();
    primary.stop();
    server.stop();
}
