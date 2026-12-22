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
