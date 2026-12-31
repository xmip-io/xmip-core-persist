//! One Storage record may span several normal network frames. The reserved
//! tag is outside every Storage record's discriminants. TLS orders the bytes
//! and authenticates the peer. The offset and total also detect omitted,
//! repeated, reordered or interleaved pages before the writer sees a request.
use super::frame::failed;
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
    Pages::open(connection, limit)?.map(Pages::rest).transpose()
}

/// A cursor bounded by one logical record. Validate each frame before
/// handing out any of its bytes, even when a field crosses several frames.
pub(in crate::storage) struct Pages<'a, R> {
    connection: &'a mut R,
    page: Vec<u8>,
    at: usize,
    total: usize,
    left: usize,
    width: usize,
}

fn number(bytes: &[u8]) -> io::Result<usize> {
    let n = bytes
        .try_into()
        .map_err(|_size| invalid("invalid Storage page number"))?;
    Ok(u32::from_be_bytes(n) as usize)
}

impl<'a, R: Read> Pages<'a, R> {
    pub(in crate::storage) fn open(
        connection: &'a mut R,
        limit: usize,
    ) -> io::Result<Option<Self>> {
        let Some(page) = net::frame::read(connection).map_err(failed)? else {
            return Ok(None);
        };
        let mut pages = Self {
            connection,
            total: page.len(),
            left: page.len(),
            page,
            at: 0,
            width: limit.min(WINDOW),
        };
        if pages.page.first() == Some(&PAGE) {
            pages.total = number(
                pages
                    .page
                    .get(1..5)
                    .ok_or_else(|| invalid("short Storage page"))?,
            )?;
            if pages.total <= limit || pages.width <= HEADER {
                return Err(invalid("invalid multipart Storage length"));
            }
            pages.left = pages.total;
            pages.validate()?;
        }
        Ok(Some(pages))
    }

    fn validate(&mut self) -> io::Result<()> {
        let n = self.left.min(self.width - HEADER);
        let page = &self.page;
        if page.len() != HEADER + n
            || page[0] != PAGE
            || number(&page[1..5])? != self.total
            || number(&page[5..9])? != self.total - self.left
        {
            return Err(invalid("invalid or out-of-order Storage page"));
        }
        self.at = HEADER;
        Ok(())
    }

    fn ready(&mut self) -> io::Result<()> {
        if self.left == 0 {
            return Err(invalid("read past the end of a Storage record"));
        }
        if self.at == self.page.len() {
            self.page = Vec::new();
            self.page = net::frame::read(self.connection)
                .map_err(failed)?
                .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
            self.validate()?;
        }
        Ok(())
    }

    pub(in crate::storage) fn peek(&self) -> Option<u8> {
        self.page.get(self.at).copied()
    }

    pub(in crate::storage) fn remaining(&self) -> usize {
        self.left
    }

    pub(in crate::storage) fn byte(&mut self) -> io::Result<u8> {
        self.ready()?;
        let byte = self.page[self.at];
        self.at += 1;
        self.left -= 1;
        Ok(byte)
    }

    pub(in crate::storage) fn take(&mut self, length: usize) -> io::Result<Vec<u8>> {
        if length > self.left {
            return Err(invalid("field exceeds Storage record"));
        }
        if length == self.left && length == self.page.len() - self.at && length >= self.at {
            let mut field = std::mem::take(&mut self.page);
            field.drain(..self.at);
            self.at = 0;
            self.left = 0;
            return Ok(field);
        }
        let mut field = Vec::new();
        while field.len() < length {
            self.ready()?;
            let n = (length - field.len()).min(self.page.len() - self.at);
            append_page(&mut field, &self.page[self.at..self.at + n], length)?;
            self.at += n;
            self.left -= n;
        }
        Ok(field)
    }

    pub(in crate::storage) fn rest(mut self) -> io::Result<Vec<u8>> {
        self.take(self.left)
    }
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
