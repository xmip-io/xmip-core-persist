//! A staged batch carries only ordered Publications and matching Stream IDs.
//! Send independently decodable slices. The server combines typed children,
//! retaining only one encoded slice at a time, before admitting one decision.
use super::super::{Publication, Request};
use super::{MAX_RECORD, WINDOW, decode, invalid, record, send};
use codec::form::Form;
use codec::writer::ByteWriter;
use std::io::{self, Read, Write};

const ROWS: u8 = 254;

pub(in crate::storage) fn ask(connection: &mut impl Write, request: &Request) -> io::Result<()> {
    write(connection, request, net::MAX_BODY)
}

pub(super) fn write(
    connection: &mut impl Write,
    request: &Request,
    limit: usize,
) -> io::Result<()> {
    let Request::PublishRecords(parent, children, ids) = request else {
        return super::super::send(connection, request);
    };
    if children.len() != ids.len() {
        return Err(invalid("one Stream per child required"));
    }
    let total = u32::try_from(children.len()).map_err(|_size| invalid("too many children"))?;
    let mut buffer = Vec::new();
    let mut start = 0;
    let mut used = 0;
    loop {
        buffer.clear();
        // Reserve the page header. A single ordinary request omits it.
        buffer.push(ROWS);
        buffer.u32_be(total);
        buffer.u32_be(u32::try_from(start).map_err(|_size| invalid("invalid child position"))?);
        let body = buffer.len();
        super::super::late::publication_header(&mut buffer, *parent);
        let count = buffer.len();
        buffer.u32_be(0);
        let mut end = start;
        let target = if start == 0 { limit } else { limit.min(WINDOW) };
        for child in &children[start..] {
            let before = buffer.len();
            child.write(&mut buffer);
            let room = buffer.len() - body + 16 * (end - start + 1) + 5;
            if end > start && room > target {
                buffer.truncate(before);
                break;
            }
            end += 1;
        }
        let rows = u32::try_from(end - start).map_err(|_size| invalid("too many rows"))?;
        buffer[count..count + 4].copy_from_slice(&rows.to_be_bytes());
        super::super::late::stream_ids(&mut buffer, &ids[start..end]);
        if start == 0 && end == children.len() {
            return send(connection, &buffer[body..], limit);
        }
        used += buffer.len();
        if used > MAX_RECORD {
            return Err(invalid("staged batch exceeds the Storage decision limit"));
        }
        send(connection, &buffer, limit)?;
        if end == children.len() {
            return Ok(());
        }
        start = end;
    }
}

pub(in crate::storage) fn request(connection: &mut impl Read) -> io::Result<Option<Request>> {
    read(connection, net::MAX_BODY)
}

pub(super) fn read(connection: &mut impl Read, limit: usize) -> io::Result<Option<Request>> {
    let Some(mut page) = record(connection, limit)? else {
        return Ok(None);
    };
    if page.first() != Some(&ROWS) {
        return decode(&page).map(Some);
    }
    let mut children = Vec::<Publication>::new();
    let mut ids = Vec::new();
    let mut expected = None;
    let mut used = 0;
    loop {
        used += page.len();
        if used > MAX_RECORD || page.len() < 9 || page[0] != ROWS {
            return Err(invalid("invalid publication page"));
        }
        let number = |b: &[u8]| {
            b.try_into()
                .map(u32::from_be_bytes)
                .map_err(|_size| invalid("short publication page"))
        };
        let total = number(&page[1..5])? as usize;
        let at = number(&page[5..9])? as usize;
        if at != children.len() || at >= total {
            return Err(invalid("out-of-order publication page"));
        }
        let Request::PublishRecords(parent, part, streams) = decode(&page[9..])? else {
            return Err(invalid("missing publication records"));
        };
        if *expected.get_or_insert((parent, total)) != (parent, total)
            || part.is_empty()
            || part.len() != streams.len()
            || part.len() > total - at
        {
            return Err(invalid("inconsistent publication page"));
        }
        children.extend(part);
        ids.extend(streams);
        if children.len() == total {
            return Ok(Some(Request::PublishRecords(parent, children, ids)));
        }
        drop(page);
        page = record(connection, limit)?
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture::crowd::publication;
    use xcore::MessageId;

    #[test]
    fn a_staged_publication_crosses_the_actual_network_ceiling() {
        let mut children = Vec::new();
        for id in 1..=17 {
            let mut child = publication(id..id + 1);
            child.message.facts.stream = Some(id);
            child.message.body = vec![u8::try_from(id).expect("id"); net::MAX_BODY / 16];
            children.push(child);
        }
        let batch = Request::PublishRecords(MessageId::new(88), children, (1..=17).collect());
        let mut wire = Vec::new();
        ask(&mut wire, &batch).expect("large write");
        drop(batch);
        assert!(wire.len() > net::MAX_BODY);
        let mut input = wire.as_slice();
        let Some(Request::PublishRecords(parent, children, ids)) =
            request(&mut input).expect("large read")
        else {
            panic!("missing batch")
        };
        assert_eq!(input, b"");
        assert_eq!(parent, MessageId::new(88));
        assert_eq!(children.len(), 17);
        assert_eq!(ids, (1..=17).collect::<Vec<_>>());
        for (child, id) in children.iter().zip(ids) {
            assert_eq!(child.message.facts.stream, Some(id));
            assert_eq!(child.message.body.len(), net::MAX_BODY / 16);
            assert!(child.message.body.iter().all(|&b| u128::from(b) == id));
        }
    }

    #[test]
    fn staged_pages_are_ordered_complete_and_compatible() {
        let children = (1..=8).map(|id| publication(id..id + 1)).collect();
        let batch = Request::PublishRecords(MessageId::new(99), children, (1..=8).collect());
        let mut small = Vec::new();
        ask(&mut small, &batch).expect("small");
        assert_eq!(&small[4..], batch.bytes());
        let mut wire = Vec::new();
        let limit = small.len() / 3;
        write(&mut wire, &batch, limit).expect("write");
        assert_eq!(wire[4], ROWS);
        assert!(read(&mut &wire[..wire.len() - 1], limit).is_err());
        assert_eq!(
            read(&mut wire.as_slice(), limit).expect("read"),
            Some(batch)
        );
        let next = 4 + u32::from_be_bytes(wire[..4].try_into().expect("length")) as usize;
        for at in [next + 8, next + 12, next + 14] {
            let mut bad = wire.clone();
            bad[at] ^= 1;
            assert!(read(&mut bad.as_slice(), limit).is_err());
        }
    }
}
