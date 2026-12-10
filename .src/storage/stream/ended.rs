//! Where a [`ChunkReader`] ends: at the Stream's first missing chunk, what
//! was read before it held to the Stream's length — and an audit record's
//! copy to its digest too — or refused in words; and a chunk's read that
//! failed, said by its kind.

use std::io;

use codec::hex;

use super::{ChunkReader, Chunked};
use crate::PersistError;

impl ChunkReader<'_> {
    /// The Stream ended at its first missing chunk: what was read before it
    /// is the whole Stream — of its length, and an audit's of its digest —
    /// or it is refused.
    pub(super) fn end(&mut self) -> io::Result<()> {
        let (read, chunks, length) = (self.read, self.next, self.length);
        let (what, said) = match self.from {
            Chunked::Ledger(stream) if read != length => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "the Stream {stream} holds {read} bytes in {chunks} chunk(s) in the Ledger, \
                     and its record says {length}: a chunk was lost or damaged after it was \
                     published"
                    ),
                ));
            }
            Chunked::Ledger(_) => {
                self.ended = true;
                return Ok(());
            }
            Chunked::Audit(audit, stream, said) => (
                format!("the Stream {stream} the audit record {audit} carries"),
                said,
            ),
            Chunked::AuditBody(audit, said) => {
                (format!("the body of the audit record {audit}"), said)
            }
        };
        // A kept copy, held to its length and to its digest.
        if read != length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "REFUSED: {what} is {read} bytes in {chunks} chunk(s), and its record says \
                 {length}: it is not the audited one"
                ),
            ));
        }
        let digest = self.digest.take().unwrap_or_default().finish();
        if digest != said {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "REFUSED: {what} is not the audited one: its bytes' SHA-256 is {}, and the \
                 record says {}",
                    hex::encode(&digest),
                    hex::encode(&said)
                ),
            ));
        }
        self.ended = true;
        Ok(())
    }
}

/// A chunk's read that failed, as [`ChunkReader`] says it: a chunk that
/// failed its tag or would not decode is not the one kept; anything else is
/// Xmip Storage not answering.
pub(super) fn unread(error: PersistError) -> io::Error {
    let kind = match error {
        PersistError::Refused { .. } | PersistError::Record { .. } => io::ErrorKind::InvalidData,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, error)
}
