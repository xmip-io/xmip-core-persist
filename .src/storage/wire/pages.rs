//! One Storage record may span several normal network frames. The reserved
//! tag is outside every Storage record's discriminants. TLS orders the bytes
//! and authenticates the peer. The offset and total also detect omitted,
//! repeated, reordered or interleaved pages before the writer sees a request.
use super::failed;
mod records;
use codec::form::Form;
pub(in crate::storage) use records::{ask, request};
use std::io::{self, Read, Write};

const PAGE: u8 = 255;
const HEADER: usize = 9;
// Only the individual field length in the current binary form is u32.
pub(in crate::storage) const WINDOW: usize = 1024 * 1024;

fn invalid(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}

pub(super) fn send(connection: &mut impl Write, bytes: &[u8], limit: usize) -> io::Result<()> {
    if bytes.len() <= limit.min(WINDOW) {
        return net::frame::write(connection, bytes).map_err(failed);
    }
    send_parts(connection, &[bytes], limit)?;
    connection.flush()
}

/// Send a logical record without assembling its fields into a contiguous buffer.
/// The caller flushes at the end of the turn, including when its last frame is large.
pub(in crate::storage) fn send_parts(
    connection: &mut impl Write,
    parts: &[&[u8]],
    limit: usize,
) -> io::Result<usize> {
    let total = parts.iter().try_fold(0_usize, |sum, part| {
        sum.checked_add(part.len())
            .ok_or_else(|| invalid("Storage decision too long"))
    })?;
    let length = u32::try_from(total).map_err(|_size| invalid("Storage decision too long"))?;
    if total <= limit {
        connection.write_all(&net::frame::prefix(total).map_err(failed)?)?;
        for part in parts {
            for block in part.chunks(WINDOW) {
                connection.write_all(block)?;
            }
        }
        return Ok(total);
    }

    let width = limit.min(WINDOW);
    if width <= HEADER {
        return Err(invalid("Storage frame too small for a page"));
    }
    let mut offset = 0;
    let mut remaining = 0;
    for mut part in parts.iter().copied() {
        while !part.is_empty() {
            if remaining == 0 {
                remaining = (total - offset).min(width - HEADER);
                begin_page(connection, length, offset, remaining)?;
            }
            let n = remaining.min(part.len());
            connection.write_all(&part[..n])?;
            part = &part[n..];
            remaining -= n;
            offset += n;
        }
    }
    Ok(total)
}

fn begin_page(
    connection: &mut impl Write,
    length: u32,
    offset: usize,
    payload: usize,
) -> io::Result<()> {
    let offset = u32::try_from(offset).map_err(|_size| invalid("Storage page offset too large"))?;
    let mut header = [0; 4 + HEADER];
    header[..4].copy_from_slice(&net::frame::prefix(HEADER + payload).map_err(failed)?);
    header[4] = PAGE;
    header[5..9].copy_from_slice(&length.to_be_bytes());
    header[9..].copy_from_slice(&offset.to_be_bytes());
    connection.write_all(&header)
}

pub(super) fn receive<T: Form>(connection: &mut impl Read, limit: usize) -> io::Result<Option<T>> {
    record(connection, limit)?
        .map(|bytes| decode(&bytes))
        .transpose()
}

fn decode<T: Form>(bytes: &[u8]) -> io::Result<T> {
    T::from_bytes(bytes).map_err(|why| invalid(&format!("a frame that is not a record: {why}")))
}

fn record(connection: &mut impl Read, limit: usize) -> io::Result<Option<Vec<u8>>> {
    record_after(connection, limit, |_, _| 0)
}

/// Give the decoder the validated first page. It can consume a header there
/// so the remaining bytes go straight into the final field's allocation.
/// Offsets always count the full record, including that header.
pub(in crate::storage) fn record_after(
    connection: &mut impl Read,
    limit: usize,
    mut header: impl FnMut(&[u8], usize) -> usize,
) -> io::Result<Option<Vec<u8>>> {
    let Some(mut page) = net::frame::read(connection).map_err(failed)? else {
        return Ok(None);
    };
    let bytes = if page.first() == Some(&PAGE) {
        let number = |b: &[u8]| {
            b.try_into()
                .map(u32::from_be_bytes)
                .map_err(|_size| invalid("invalid Storage page number"))
        };
        let total = number(
            page.get(1..5)
                .ok_or_else(|| invalid("short Storage page"))?,
        )? as usize;
        if total <= limit {
            return Err(invalid("invalid multipart Storage length"));
        }
        let width = limit.min(WINDOW);
        if width <= HEADER {
            return Err(invalid("Storage frame too small for a page"));
        }
        let mut bytes = Vec::new();
        let mut offset = 0;
        let mut skipped = 0;
        loop {
            let n = (total - offset).min(width - HEADER);
            if page.len() != HEADER + n
                || page[0] != PAGE
                || number(&page[1..5])? as usize != total
                || number(&page[5..9])? as usize != offset
            {
                return Err(invalid("invalid or out-of-order Storage page"));
            }
            let mut payload = &page[HEADER..];
            if offset == 0 {
                skipped = header(payload, total);
                payload = payload
                    .get(skipped..)
                    .ok_or_else(|| invalid("invalid record header"))?;
            }
            append_page(&mut bytes, payload, total - skipped)?;
            offset += n;
            if offset == total {
                break;
            }
            page = net::frame::read(connection)
                .map_err(failed)?
                .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        }
        bytes
    } else {
        let skipped = header(&page, page.len());
        if skipped > page.len() {
            return Err(invalid("invalid record header"));
        }
        if skipped != 0 {
            page.drain(..skipped);
        }
        page
    };
    Ok(Some(bytes))
}

// Grow only as validated bytes arrive. A claimed length alone cannot
// cause a large allocation on a disconnected or malformed stream.
fn append_page(bytes: &mut Vec<u8>, payload: &[u8], total: usize) -> io::Result<()> {
    if bytes.capacity() - bytes.len() < payload.len() {
        let target = bytes
            .capacity()
            .saturating_mul(2)
            .max(bytes.len() + payload.len())
            .min(total);
        bytes
            .try_reserve_exact(target - bytes.len())
            .map_err(io::Error::other)?;
    }
    bytes.extend_from_slice(payload);
    Ok(())
}

#[cfg(test)]
mod tests;
