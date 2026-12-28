//! What a primary sends a standby following it, frame after frame on the
//! connection the standby asked on, what the standby it names its successor
//! as it stops in order answers it on that connection — and the primary's
//! acknowledgment of that answer — and what a Storage node says of its
//! standing (`super`).

mod incoming;
pub(super) use incoming::receive;

use codec::CodecError;
use codec::cursor::Cursor;
use codec::field;
use codec::form::Form;
use codec::writer::ByteWriter;

use super::bootstrap::Bootstrap;
use super::copies::DATABASES;
use crate::{BorrowedChange, Change, Entry};

/// What a Storage node is now, as it answers a node or another Storage
/// node asking (`Request::Standing`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Standing {
    /// This Storage node's process, new each time it starts: how a Storage
    /// node finds itself among those its configuration lists.
    pub process: u128,
    /// Whether it is the primary, serving every operation; else a standby,
    /// or one still finding its primary.
    pub primary: bool,
    /// The epoch it is in: raised by each promotion, so a primary of an
    /// earlier epoch is known for one (ADR-0056, amendment 2026-10-22).
    pub epoch: u64,
    /// The history its writes are numbered in.
    pub history: u128,
    /// The number of the next write each database takes.
    pub next: [u64; DATABASES],
    /// How far its bootstrap by a whole copy is: it is not promoted until
    /// ready (ADR-0056, amendment 2026-11-12).
    pub bootstrap: Bootstrap,
}

impl Standing {
    /// How many writes it holds of its history, all databases together:
    /// of two standbys of one history, the one holding more is promoted.
    #[must_use]
    pub fn held(&self) -> u64 {
        total(self.next)
    }
}

/// `numbers` together, a peer's, and `u64::MAX` where that is past it.
pub(super) fn total(numbers: impl IntoIterator<Item = u64>) -> u64 {
    numbers.into_iter().fold(0, u64::saturating_add)
}

impl Form for Standing {
    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.process);
        out.byte(u8::from(self.primary));
        out.u64_be(self.epoch);
        out.u128_be(self.history);
        for next in self.next {
            out.u64_be(next);
        }
        self.bootstrap.write(out);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            process: cursor.u128_be()?,
            primary: cursor.byte()? != 0,
            epoch: cursor.u64_be()?,
            history: cursor.u128_be()?,
            next: [cursor.u64_be()?, cursor.u64_be()?, cursor.u64_be()?],
            bootstrap: Bootstrap::read(cursor)?,
        })
    }
}

/// Where a standby asks to be followed from: the epoch it knows, the
/// history it holds and the next write of each database. Its place among
/// the Storage nodes listed is never its own word: the primary works it out
/// from the certificate the standby proved (`super::followers`; ADR-0056,
/// amendment 2026-11-24).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Follow {
    /// Dedicated witness claim key, absent on the original protocol.
    pub witness: Option<(u128, String)>,
    pub epoch: u64,
    pub history: u128,
    pub next: [u64; DATABASES],
}

impl Form for Follow {
    fn write(&self, out: &mut Vec<u8>) {
        out.u64_be(self.epoch);
        out.u128_be(self.history);
        for next in self.next {
            out.u64_be(next);
        }
        if let Some((set, address)) = &self.witness {
            out.u128_be(*set);
            field::text(out, address);
        }
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            epoch: cursor.u64_be()?,
            history: cursor.u128_be()?,
            next: [cursor.u64_be()?, cursor.u64_be()?, cursor.u64_be()?],
            witness: if cursor.is_empty() {
                None
            } else {
                Some((cursor.u128_be()?, field::read_text(cursor)?))
            },
        })
    }
}

/// One frame from a primary to a standby following it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Shipped {
    /// Nothing written meanwhile; the primary is there, in its epoch.
    Beat(u64),
    /// A write of a database, numbered, its changes as the engine took them.
    Copy(u8, u64, Vec<Change>),
    /// Database, write number, first change, total changes and this contiguous range.
    Part(u8, u64, u64, u64, Vec<Change>),
    /// The standby is copied whole: the history it then holds, the epoch,
    /// and each database's data key, handed inside the mutual TLS
    /// (`secret::DataKey::handed`).
    Whole(u128, u64, Vec<Vec<u8>>),
    /// Preserve existing records until compared with the primary.
    Reconcile(u128, u64, Vec<Vec<u8>>),
    /// Ordered engine keys and sealed-value digests. Empty ends a database.
    Inventory(u8, Vec<Entry>),
    /// Entries of a database copied whole, in the order of their keys.
    Entries(u8, Vec<Entry>),
    /// A database's pages all handed on: its copies follow from the write
    /// numbered first, and what the pages hold is one state of the
    /// primary's once the standby has replayed up to the write numbered
    /// second (`super::bootstrap`).
    Copied(u8, u64, u64),
    /// The Storage node asked is not the primary, in words.
    Declined(String),
    /// The primary stopped in order, in its epoch: every write it took was
    /// handed on, the next of each database numbered as given, and the
    /// standby at the place given, where one is, succeeds it
    /// (`super::succession`).
    Stopped(u64, [u64; DATABASES], Option<u32>),
    /// The primary stopped in order read that its successor kept this
    /// epoch (`Succeeding::Kept`): it can never be promoted in it, so its
    /// successor need not ask it (`super::succession`; ADR-0056, amendment
    /// 2026-11-24).
    Acknowledged(u64),
}

/// What the standby a primary stopping in order names its successor answers
/// it (`Shipped::Stopped`): that it is keeping the next epoch still, each
/// beat its disk takes past the first, so its primary waits for as long as
/// it hears it (ADR-0056, amendment 2026-12-05); then the epoch it kept,
/// durable, to be promoted in, or why it does not succeed it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Succeeding {
    Kept(u64),
    Declined(String),
    Keeping,
}

impl Form for Succeeding {
    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::Kept(epoch) => {
                out.byte(0);
                out.u64_be(*epoch);
            }
            Self::Declined(reason) => {
                out.byte(1);
                field::text(out, reason);
            }
            Self::Keeping => {
                out.byte(2);
            }
        }
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(match cursor.byte()? {
            0 => Self::Kept(cursor.u64_be()?),
            1 => Self::Declined(field::read_text(cursor)?),
            2 => Self::Keeping,
            other => return Err(CodecError::new(format!("no answer is numbered {other}"))),
        })
    }
}

fn write_change(out: &mut Vec<u8>, (key, value): BorrowedChange<'_>) {
    field::counted(out, key);
    out.byte(u8::from(value.is_some()));
    if let Some(value) = value {
        field::counted(out, value);
    }
}

fn database(cursor: &mut Cursor<'_>) -> codec::Result<u8> {
    let database = cursor.byte()?;
    if usize::from(database) < DATABASES {
        Ok(database)
    } else {
        Err(CodecError::new(format!(
            "no database is numbered {database}"
        )))
    }
}

fn read_change(cursor: &mut Cursor<'_>) -> codec::Result<Change> {
    let key = field::read_counted(cursor)?.to_vec();
    let value = match cursor.byte()? {
        0 => None,
        _ => Some(field::read_counted(cursor)?.to_vec()),
    };
    Ok((key, value))
}

fn write_count(out: &mut Vec<u8>, count: usize) {
    out.how_many(count);
}

/// Encode directly from the primary's retained changes, one page at a time.
pub(super) fn fields(
    changes: &[Change],
) -> impl ExactSizeIterator<Item = BorrowedChange<'_>> + Clone {
    changes
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_deref()))
}

pub(super) fn write_copy<'a>(
    out: &mut Vec<u8>,
    database: u8,
    number: u64,
    page: Option<(u64, u64)>,
    changes: impl ExactSizeIterator<Item = BorrowedChange<'a>>,
) {
    copy_header(out, database, number, page, changes.len());
    for change in changes {
        write_change(out, change);
    }
}

fn copy_header(
    out: &mut Vec<u8>,
    database: u8,
    number: u64,
    page: Option<(u64, u64)>,
    count: usize,
) {
    out.byte(if page.is_some() { 8 } else { 1 });
    out.byte(database);
    out.u64_be(number);
    if let Some((first, total)) = page {
        out.u64_be(first);
        out.u64_be(total);
    }
    write_count(out, count);
}

fn entries_header(out: &mut Vec<u8>, database: u8, count: usize) {
    out.byte(3);
    out.byte(database);
    write_count(out, count);
}

/// A large snapshot entry in the ordinary Entries format. Only its
/// header and the two lengths are written into scratch.
pub(super) fn entry<'a>(
    scratch: &'a mut Vec<u8>,
    database: u8,
    (key, value): &'a Entry,
) -> [&'a [u8]; 4] {
    scratch.clear();
    entries_header(scratch, database, 1);
    scratch.varint(key.len() as u64);
    let at = scratch.len();
    scratch.varint(value.len() as u64);
    let (header, length) = scratch.split_at(at);
    [header, key, length, value]
}

/// Keep both counted fields borrowed when a single change fills a page.
/// Only the framing, lengths and presence marker need scratch space.
pub(super) fn single<'a>(
    scratch: &'a mut Vec<u8>,
    database: u8,
    number: u64,
    page: Option<(u64, u64)>,
    (key, value): BorrowedChange<'a>,
) -> [&'a [u8]; 4] {
    scratch.clear();
    copy_header(scratch, database, number, page, 1);
    scratch.varint(key.len() as u64);
    let at = scratch.len();
    scratch.byte(u8::from(value.is_some()));
    if let Some(value) = value {
        scratch.varint(value.len() as u64);
    }
    let (header, marker) = scratch.split_at(at);
    [header, key, marker, value.unwrap_or_default()]
}

impl Form for Shipped {
    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::Beat(epoch) => {
                out.byte(0);
                out.u64_be(*epoch);
            }
            Self::Copy(database, number, changes) => {
                write_copy(out, *database, *number, None, fields(changes));
            }
            Self::Whole(history, epoch, keys) | Self::Reconcile(history, epoch, keys) => {
                out.byte(if matches!(self, Self::Whole(..)) {
                    2
                } else {
                    9
                });
                out.u128_be(*history);
                out.u64_be(*epoch);
                write_count(out, keys.len());
                for key in keys {
                    field::counted(out, key);
                }
            }
            Self::Entries(database, entries) | Self::Inventory(database, entries) => {
                if matches!(self, Self::Inventory(..)) {
                    out.byte(10).byte(*database);
                    write_count(out, entries.len());
                } else {
                    entries_header(out, *database, entries.len());
                }
                for (key, value) in entries {
                    field::counted(out, key);
                    field::counted(out, value);
                }
            }
            Self::Copied(database, from, through) => {
                out.byte(4);
                out.byte(*database);
                out.u64_be(*from);
                out.u64_be(*through);
            }
            Self::Declined(reason) => {
                out.byte(5);
                field::text(out, reason);
            }
            Self::Stopped(epoch, next, successor) => {
                out.byte(6);
                out.u64_be(*epoch);
                for next in next {
                    out.u64_be(*next);
                }
                field::optional(out, *successor, |out, place| {
                    out.u32_be(place);
                });
            }
            Self::Part(database, number, first, total, changes) => {
                write_copy(
                    out,
                    *database,
                    *number,
                    Some((*first, *total)),
                    fields(changes),
                );
            }
            Self::Acknowledged(epoch) => {
                out.byte(7);
                out.u64_be(*epoch);
            }
        }
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(match cursor.byte()? {
            0 => Self::Beat(cursor.u64_be()?),
            tag @ (1 | 8) => incoming::changes(cursor, tag)?,
            tag @ (2 | 3 | 9 | 10) => incoming::snapshot(cursor, tag)?,
            4 => Self::Copied(database(cursor)?, cursor.u64_be()?, cursor.u64_be()?),
            5 => Self::Declined(field::read_text(cursor)?),
            6 => Self::Stopped(
                cursor.u64_be()?,
                [cursor.u64_be()?, cursor.u64_be()?, cursor.u64_be()?],
                field::read_optional(cursor, Cursor::u32_be)?,
            ),
            7 => Self::Acknowledged(cursor.u64_be()?),
            other => return Err(CodecError::new(format!("no frame is numbered {other}"))),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_buffer_carries_successive_borrowed_pages_without_stale_changes() {
        let changes = [(vec![1], Some(vec![2; 1024])), (vec![3], None)];
        let mut bytes = Vec::new();
        for (index, change) in changes.iter().enumerate() {
            bytes.clear();
            write_copy(
                &mut bytes,
                2,
                17,
                Some((index as u64, 2)),
                fields(std::slice::from_ref(change)),
            );
            assert_eq!(
                Shipped::from_bytes(&bytes).expect("page"),
                Shipped::Part(2, 17, index as u64, 2, vec![change.clone()])
            );
        }
    }

    #[test]
    fn every_frame_and_a_standing_cross_the_wire_as_they_were() {
        let frames = [
            Shipped::Beat(3),
            Shipped::Copy(
                1,
                9,
                vec![(b"k".to_vec(), Some(b"v".to_vec())), (b"g".to_vec(), None)],
            ),
            Shipped::Whole(7, 2, vec![vec![1; 32], vec![2; 32], vec![3; 32]]),
            Shipped::Reconcile(7, 2, vec![vec![4; 32]; 3]),
            Shipped::Inventory(1, vec![(b"key".to_vec(), vec![5; 32])]),
            Shipped::Inventory(1, vec![]),
            Shipped::Entries(2, vec![(b"k".to_vec(), b"v".to_vec())]),
            Shipped::Copied(0, 12, 15),
            Shipped::Declined("a standby".to_string()),
            Shipped::Stopped(4, [12, 3, 7], Some(1)),
            Shipped::Stopped(4, [12, 3, 7], None),
            Shipped::Part(1, 2, 0, 2, vec![(vec![3], None)]),
            Shipped::Acknowledged(5),
        ];
        for frame in frames {
            assert_eq!(Shipped::from_bytes(&frame.bytes()).expect("read"), frame);
        }
        for answer in [
            Succeeding::Kept(5),
            Succeeding::Declined("not ready".to_string()),
            Succeeding::Keeping,
        ] {
            assert_eq!(
                Succeeding::from_bytes(&answer.bytes()).expect("read"),
                answer
            );
        }
        let catching_up = Bootstrap::CatchingUp {
            epoch: 2,
            through: [4, 2, 3],
        };
        for bootstrap in [Bootstrap::Ready, Bootstrap::Copying, catching_up] {
            let standing = Standing {
                process: 5,
                primary: false,
                epoch: 2,
                history: 8,
                next: [1, 2, 3],
                bootstrap,
            };
            assert_eq!(
                Standing::from_bytes(&standing.bytes()).expect("read"),
                standing
            );
            assert_eq!(standing.held(), 6);
        }
        assert!(Shipped::from_bytes(&[1, 3, 0, 0, 0, 0, 0, 0, 0, 0]).is_err());
    }
}
