//! One write in the frames a standby takes it in, the same whether it is
//! handed on as it is kept or read back from the file a replay keeps
//! (`super::super::replay`).

use std::io::Write;

use super::super::super::wire;
use super::super::replay::Replay;
use super::{TURN, output};

/// One sealed page of a larger transaction. A single large final value
/// travels separately so that the frame encoder never copies it.
pub(in super::super) fn encode_page(
    target: &mut impl Write,
    (database, number): (u8, u64),
    first: usize,
    count: usize,
    page: &crate::Sealed,
) -> std::io::Result<(u64, u64)> {
    let mut output = output::Output::default();
    let mut start = 0;
    while start < page.len() {
        let mut end = start + 1;
        let size =
            |(key, value): crate::BorrowedChange<'_>| key.len() + value.map_or(0, <[u8]>::len);
        if size(page.change(start)) < wire::WINDOW {
            while end < page.len() && size(page.change(end)) < wire::WINDOW {
                end += 1;
            }
        }
        let position = (end - start != count).then_some(((first + start) as u64, count as u64));
        output.send(
            target,
            database,
            number,
            position,
            (start..end).map(|i| page.change(i)),
        )?;
        start = end;
    }
    output.complete(target)
}

/// Produce exactly the same frames for file-backed and live replay.
pub(in super::super) fn encode(
    target: &mut impl Write,
    database: u8,
    number: u64,
    changes: &Replay,
) -> std::io::Result<(u64, u64)> {
    let mut output = output::Output::default();
    emit(&mut output, target, database, number, changes)?;
    output.complete(target)
}

pub(super) fn emit(
    output: &mut output::Output,
    connection: &mut impl Write,
    database: u8,
    number: u64,
    changes: &Replay,
) -> std::io::Result<()> {
    let mut start = 0;
    loop {
        let end = boundary(changes, start, TURN);
        let page =
            (start != 0 || end != changes.len()).then_some((start as u64, changes.len() as u64));
        output.send(
            connection,
            database,
            number,
            page,
            changes.range(start..end),
        )?;
        if end == changes.len() {
            return Ok(());
        }
        start = end;
    }
}

/// Never split a database entry. One large value travels by itself.
fn boundary(changes: &Replay, start: usize, limit: usize) -> usize {
    let mut size = 0;
    for (offset, (key, value)) in changes.range(start..changes.len()).enumerate() {
        size += key.len() + value.map_or(0, <[u8]>::len) + 21;
        if offset > 0 && size > limit {
            return start + offset;
        }
    }
    changes.len()
}
