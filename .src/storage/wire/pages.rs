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
// Bound a logical decision independently of the size declared by the sender.
// This is an admission ceiling, never an allocation based on the first header.
const MAX_RECORD: usize = net::MAX_BODY * 4;
const WINDOW: usize = 1024 * 1024;

fn invalid(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}

pub(super) fn send(connection: &mut impl Write, bytes: &[u8], limit: usize) -> io::Result<()> {
    if bytes.len() <= limit {
        return net::frame::write(connection, bytes).map_err(failed);
    }
    if bytes.len() > MAX_RECORD {
        return Err(invalid("Storage decision exceeds the multipart byte limit"));
    }
    let length =
        u32::try_from(bytes.len()).map_err(|_size| invalid("Storage decision too long"))?;
    let width = limit.min(WINDOW) - HEADER;
    let mut page = Vec::with_capacity(width + HEADER);
    page.push(PAGE);
    page.extend_from_slice(&length.to_be_bytes());
    let mut offset = 0_u32;
    for part in bytes.chunks(width) {
        page.truncate(5);
        page.extend_from_slice(&offset.to_be_bytes());
        page.extend_from_slice(part);
        net::frame::write(connection, &page).map_err(failed)?;
        offset += u32::try_from(part.len()).map_err(|_size| invalid("Storage page too long"))?;
    }
    Ok(())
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
        if total <= limit || total > MAX_RECORD {
            return Err(invalid("invalid multipart Storage length"));
        }
        let mut bytes = Vec::new();
        loop {
            let n = (total - bytes.len()).min(limit.min(WINDOW) - HEADER);
            if page.len() != HEADER + n
                || page[0] != PAGE
                || number(&page[1..5])? as usize != total
                || number(&page[5..9])? as usize != bytes.len()
            {
                return Err(invalid("invalid or out-of-order Storage page"));
            }
            if bytes.capacity() - bytes.len() < n {
                // Geometric growth, capped at the validated total. Never reserve a
                // whole decision merely because a peer sent its first page.
                let target = bytes
                    .capacity()
                    .saturating_mul(2)
                    .max(bytes.len() + n)
                    .min(total);
                bytes
                    .try_reserve_exact(target - bytes.len())
                    .map_err(io::Error::other)?;
            }
            bytes.extend_from_slice(&page[HEADER..]);
            if bytes.len() == total {
                break;
            }
            page = net::frame::read(connection)
                .map_err(failed)?
                .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        }
        bytes
    } else {
        page
    };
    Ok(Some(bytes))
}

#[cfg(test)]
mod tests;
