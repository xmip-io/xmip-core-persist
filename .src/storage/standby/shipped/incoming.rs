//! A single large value can own the receive buffer. All other frames
//! use the same decoder as before, including keys spanning multiple pages.
use std::io::{self, Read};

use super::{Change, Cursor, Form, Shipped, database, field, read_change};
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
    let changes = (0..cursor.u32_be()?)
        .map(|_| read_change(cursor))
        .collect::<codec::Result<_>>()?;
    Ok(header.finish(changes))
}

struct Single {
    header: Header,
    key: Vec<u8>,
    consumed: usize,
}

impl Single {
    fn read(first: &[u8], total: usize) -> Option<Self> {
        let mut cursor = Cursor::new(first);
        let tag @ (1 | 8) = cursor.byte().ok()? else {
            return None;
        };
        let header = Header::read(&mut cursor, tag).ok()?;
        if cursor.u32_be().ok()? != 1 {
            return None;
        }
        let key = field::read_counted(&mut cursor).ok()?;
        if cursor.byte().ok()? != 1 {
            return None;
        }
        let length = usize::try_from(cursor.varint().ok()?).ok()?;
        let consumed = first.len() - cursor.remaining().len();
        if consumed.checked_add(length)? != total {
            return None;
        }
        Some(Self {
            header,
            key: key.to_vec(),
            consumed,
        })
    }
}

pub(in crate::storage::standby) fn receive(
    connection: &mut impl Read,
) -> io::Result<Option<Shipped>> {
    read(connection, net::MAX_BODY, wire::WINDOW)
}

fn read(connection: &mut impl Read, limit: usize, threshold: usize) -> io::Result<Option<Shipped>> {
    let mut single = None;
    let bytes = wire::record_after(connection, limit, |first, total| {
        if total >= threshold {
            single = Single::read(first, total);
        }
        single.as_ref().map_or(0, |item| item.consumed)
    })?;
    let Some(bytes) = bytes else { return Ok(None) };
    if let Some(item) = single {
        return Ok(Some(item.header.finish(vec![(item.key, Some(bytes))])));
    }
    Shipped::from_bytes(&bytes)
        .map(Some)
        .map_err(|why| io::Error::new(io::ErrorKind::InvalidData, why.to_string()))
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
        let raw = large.bytes();
        let item = Single::read(&raw[..55], raw.len()).expect("header fits the first page");
        assert_eq!(item.consumed, raw.len() - 500);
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
        assert!(Single::read(&raw, raw.len()).is_none());
        let mut malformed = Vec::new();
        wire::send_parts(&mut malformed, &[&raw], LIMIT).expect("frames");
        assert!(read(&mut malformed.as_slice(), LIMIT, 0).is_err());
    }

    #[test]
    fn ordinary_frames_and_keys_across_pages_still_decode() {
        for expected in [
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
