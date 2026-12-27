//! Decode large replica writes one counted field at a time. Nothing
//! reaches the engine before the entire logical record has been checked.
use std::io::{self, Read};

use super::{Change, Cursor, Form, Shipped, database, read_change};
use crate::storage::wire;

struct Header {
    database: u8,
    number: u64,
    page: Option<(u64, u64)>,
}

impl Header {
    fn read(cursor: &mut Cursor<'_>, tag: u8) -> codec::Result<Self> {
        let database = database(cursor)?;
        let number = cursor.u64_be()?;
        let page = if tag == 8 {
            Some((cursor.u64_be()?, cursor.u64_be()?))
        } else {
            None
        };
        Ok(Self {
            database,
            number,
            page,
        })
    }

    fn finish(self, changes: Vec<Change>) -> Shipped {
        match self.page {
            Some((first, total)) => {
                Shipped::Part(self.database, self.number, first, total, changes)
            }
            None => Shipped::Copy(self.database, self.number, changes),
        }
    }
}

pub(super) fn changes(cursor: &mut Cursor<'_>, tag: u8) -> codec::Result<Shipped> {
    let header = Header::read(cursor, tag)?;
    let changes = (0..cursor.how_many()?)
        .map(|_| read_change(cursor))
        .collect::<codec::Result<_>>()?;
    Ok(header.finish(changes))
}

/// A full snapshot and an incremental inventory share the key and entry forms.
pub(super) fn snapshot(cursor: &mut Cursor<'_>, tag: u8) -> codec::Result<Shipped> {
    use codec::{CodecError, field};
    Ok(match tag {
        2 | 9 => {
            let (history, epoch) = (cursor.u128_be()?, cursor.u64_be()?);
            let keys = (0..cursor.how_many()?)
                .map(|_| field::read_counted(cursor).map(<[u8]>::to_vec))
                .collect::<Result<_, _>>()?;
            if tag == 2 {
                Shipped::Whole(history, epoch, keys)
            } else {
                Shipped::Reconcile(history, epoch, keys)
            }
        }
        3 | 10 => {
            let database = database(cursor)?;
            let count = cursor.how_many()?;
            if tag == 10 && count as usize > super::super::ship::PAGE {
                return Err(CodecError::new("oversized replication inventory"));
            }
            let entries = (0..count)
                .map(|_| {
                    Ok((
                        field::read_counted(cursor)?.to_vec(),
                        field::read_counted(cursor)?.to_vec(),
                    ))
                })
                .collect::<codec::Result<_>>()?;
            if tag == 3 {
                Shipped::Entries(database, entries)
            } else {
                Shipped::Inventory(database, entries)
            }
        }
        _ => return Err(CodecError::new("unknown snapshot frame")),
    })
}

fn invalid(why: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}

fn counted(pages: &mut wire::Pages<'_, impl Read>) -> io::Result<Vec<u8>> {
    let mut prefix = [0; codec::varint::MAX_LENGTH];
    for byte in &mut prefix {
        *byte = pages.byte()?;
        if *byte < 128 {
            break;
        }
    }
    let (length, _) = codec::varint::decode(&prefix).map_err(invalid)?;
    pages.take(usize::try_from(length).map_err(invalid)?)
}

pub(in crate::storage::standby) fn receive(
    connection: &mut impl Read,
) -> io::Result<Option<Shipped>> {
    read(connection, net::MAX_BODY, wire::WINDOW)
}

fn read(connection: &mut impl Read, limit: usize, threshold: usize) -> io::Result<Option<Shipped>> {
    let Some(mut pages) = wire::Pages::open(connection, limit)? else {
        return Ok(None);
    };
    if pages.remaining() < threshold || !matches!(pages.peek(), Some(1 | 3 | 8)) {
        return Shipped::from_bytes(&pages.rest()?)
            .map(Some)
            .map_err(invalid);
    }
    let tag = pages.byte()?;
    let record = if tag == 3 {
        let fixed = pages.take(5)?;
        let mut cursor = Cursor::new(&fixed);
        let db = database(&mut cursor).map_err(invalid)?;
        let count = cursor.how_many().map_err(invalid)?;
        let mut entries = Vec::new();
        for _ in 0..count {
            entries.push((counted(&mut pages)?, counted(&mut pages)?));
        }
        Shipped::Entries(db, entries)
    } else {
        replica(&mut pages, tag)?
    };
    if pages.remaining() != 0 {
        return Err(invalid("trailing bytes in replica record"));
    }
    Ok(Some(record))
}

fn replica(pages: &mut wire::Pages<'_, impl Read>, tag: u8) -> io::Result<Shipped> {
    // Database, sequence, optional page position and total, change count.
    let position = if tag == 8 { 16 } else { 0 };
    let fixed = pages.take(1 + 8 + position + 4)?;
    let mut cursor = Cursor::new(&fixed);
    let header = Header::read(&mut cursor, tag).map_err(invalid)?;
    let count = cursor.how_many().map_err(invalid)?;
    let mut changes = Vec::new();
    for _ in 0..count {
        let key = counted(pages)?;
        let value = (pages.byte()? != 0).then(|| counted(pages)).transpose()?;
        changes.push((key, value));
    }
    Ok(header.finish(changes))
}

#[cfg(test)]
mod tests {
    use super::*;
    const LIMIT: usize = 64;

    fn frames(record: &Shipped) -> Vec<u8> {
        let mut bytes = Vec::new();
        wire::send_parts(&mut bytes, &[&record.bytes()], LIMIT).expect("frames");
        bytes
    }

    #[test]
    fn one_value_uses_the_remaining_pages_and_stops_before_the_next_frame() {
        let large = Shipped::Part(1, 7, 2, 4, vec![(vec![5; 8], Some(vec![6; 500]))]);
        let mut input = frames(&large);
        let next = Shipped::Beat(13);
        input.extend(frames(&next));
        let mut stream = input.as_slice();
        for expected in [large, next] {
            assert_eq!(read(&mut stream, LIMIT, 0).expect("read"), Some(expected));
        }
        assert_eq!(stream, b"");
    }

    #[test]
    fn truncated_or_reordered_pages_and_false_value_lengths_are_refused() {
        let copy = Shipped::Copy(0, 7, vec![(vec![1], Some(vec![2; 300]))]);
        let mut input = frames(&copy);
        assert!(read(&mut &input[..input.len() - 1], LIMIT, 0).is_err());
        let next = LIMIT + 4;
        input[next + 12] ^= 1;
        assert!(read(&mut input.as_slice(), LIMIT, 0).is_err());

        let mut raw = copy.bytes();
        raw.push(0);
        let mut malformed = Vec::new();
        wire::send_parts(&mut malformed, &[&raw], LIMIT).expect("frames");
        assert!(read(&mut malformed.as_slice(), LIMIT, 0).is_err());
    }

    #[test]
    fn every_field_can_cross_pages_without_consuming_the_next_write() {
        let write = Shipped::Part(
            1,
            7,
            0,
            4,
            vec![
                (vec![1; 141], Some(vec![2; 300])),
                (vec![], None),
                (vec![3; 200], Some(vec![])),
                (vec![4], Some(vec![5; 155])),
            ],
        );
        for limit in 10..=72 {
            let mut input = Vec::new();
            wire::send_parts(&mut input, &[&write.bytes()], limit).expect("pages");
            let next = Shipped::Beat(12);
            wire::send_parts(&mut input, &[&next.bytes()], limit).expect("beat");
            let mut stream = input.as_slice();
            for expected in [&write, &next] {
                assert_eq!(
                    read(&mut stream, limit, 0).expect("read").as_ref(),
                    Some(expected)
                );
            }
            assert_eq!(stream, b"");
        }
    }

    #[test]
    fn an_invalid_field_length_cannot_borrow_bytes_from_the_next_record() {
        let copy = Shipped::Copy(0, 7, vec![(vec![], None)]);
        for prefix in [vec![255; 10], vec![128], vec![127]] {
            let mut raw = copy.bytes();
            raw.truncate(raw.len() - 2);
            raw.extend(prefix);
            let mut bytes = Vec::new();
            wire::send_parts(&mut bytes, &[&raw], LIMIT).expect("frame");
            let next = Shipped::Beat(9);
            bytes.extend(frames(&next));
            let mut input = bytes.as_slice();
            assert!(read(&mut input, LIMIT, 0).is_err());
            assert_eq!(read(&mut input, LIMIT, 0).expect("next"), Some(next));
        }
    }

    #[test]
    fn ordinary_frames_and_keys_across_pages_still_decode() {
        for expected in [
            Shipped::Entries(1, vec![(vec![3; 200], vec![4; 500]), (vec![], vec![])]),
            Shipped::Copy(0, 1, vec![(vec![3], Some(vec![4; 4]))]),
            Shipped::Copy(0, 2, vec![(vec![5; 200], Some(vec![6; 500]))]),
            Shipped::Copy(0, 3, vec![(vec![7], None), (vec![8], Some(vec![9; 100]))]),
        ] {
            let input = frames(&expected);
            assert_eq!(
                read(&mut input.as_slice(), LIMIT, 0).expect("read"),
                Some(expected)
            );
        }
    }
}
