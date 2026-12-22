//! Oversized encrypted replay frames. Streamed transactions finish the
//! scratch file before commit. Only successful writes enter replay.
use super::super::{Shipped, ship, shipped};
use super::Replay;
use crate::storage::wire::WINDOW;
use crate::{Change, PageSource, PersistError};
use secret::DataKey;
use std::fs::File;
use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use xcore::lock::Locked;

pub(in crate::storage::standby) struct Spill {
    file: Mutex<File>,
    key: DataKey,
    length: u64,
    failed: AtomicBool,
    pub(in crate::storage::standby) frames: u64,
    pub(in crate::storage::standby) bytes: u64,
}

impl Spill {
    pub(super) fn save(database: u8, number: u64, write: &Replay) -> io::Result<Self> {
        let mut writer = Blocks::new()?;
        let counts = ship::encode(&mut writer, database, number, write)?;
        Self::finish(writer, counts)
    }

    // The final flush is part of the producer. Any error reaches the engine
    // while it can still discard its native batch or roll back the transaction.
    pub(in crate::storage::standby) fn stream(
        id: (u8, u64),
        count: usize,
        source: &mut PageSource<'_>,
        apply: impl FnOnce(&mut PageSource<'_>) -> Result<(), PersistError>,
    ) -> Result<Self, PersistError> {
        let mut ready = None;
        apply(&mut |sink| {
            let mut writer = Blocks::new().map_err(failed)?;
            let mut first = 0;
            let mut totals = (0, 0);
            source(&mut |page| {
                if page
                    .iter()
                    .any(|(key, _)| key.starts_with(crate::encrypted_store::OWN))
                {
                    return Err(failed("private replica key in a record page"));
                }
                let (frames, bytes) =
                    ship::encode_page(&mut writer, id, first, count, page).map_err(failed)?;
                totals.0 += frames;
                totals.1 += bytes;
                first += page.len();
                sink(page)
            })?;
            if first != count {
                return Err(failed("incomplete sealed transaction"));
            }
            ready = Some(Self::finish(writer, totals).map_err(failed)?);
            Ok(())
        })?;
        ready.ok_or_else(|| failed("engine did not consume sealed transaction"))
    }

    fn finish(mut writer: Blocks, (frames, bytes): (u64, u64)) -> io::Result<Self> {
        writer.last()?;
        writer.file.flush()?;
        Ok(Self {
            file: Mutex::new(writer.file),
            key: writer.key,
            length: writer.length,
            failed: AtomicBool::new(false),
            frames,
            bytes,
        })
    }

    pub(super) fn available(&self) -> bool {
        !self.failed.load(Ordering::Acquire)
    }

    pub(in crate::storage::standby) fn reader(&self) -> impl Read + '_ {
        Reader {
            spill: self,
            offset: 0,
            block: Cursor::new(Vec::new()),
        }
    }

    // Only the compatibility history API asks for all rows at once.
    pub(super) fn rows(&self) -> io::Result<Vec<Change>> {
        let mut reader = self.reader();
        let mut rows = Vec::new();
        for _ in 0..self.frames {
            match shipped::receive(&mut reader)? {
                Some(Shipped::Copy(_, _, changes) | Shipped::Part(_, _, _, _, changes)) => {
                    rows.extend(changes);
                }
                _ => return Err(io::Error::from(io::ErrorKind::InvalidData)),
            }
        }
        Ok(rows)
    }

    fn block(&self, offset: u64) -> io::Result<Vec<u8>> {
        let length = (self.length - offset).min(WINDOW as u64);
        let length = usize::try_from(length).map_err(io::Error::other)?;
        let mut sealed = vec![0; DataKey::sealed_length(length)];
        // Hold the shared handle only for this read, never across socket I/O.
        {
            let mut file = self.file.locked();
            let at = (offset / WINDOW as u64) * DataKey::sealed_length(WINDOW) as u64;
            file.seek(SeekFrom::Start(at))?;
            file.read_exact(&mut sealed)?;
        }
        self.key
            .open(&offset.to_be_bytes(), &sealed)
            .map_err(io::Error::other)
    }
}

/// Several complete, consecutive writes in the existing encrypted frame format.
/// Finish only between writes, so a segment can be handed on as a single unit.
pub(super) struct Segment {
    blocks: Blocks,
    frames: u64,
    bytes: u64,
}

impl Segment {
    pub(super) fn new() -> io::Result<Self> {
        Ok(Self {
            blocks: Blocks::new()?,
            frames: 0,
            bytes: 0,
        })
    }

    pub(super) fn append(&mut self, database: u8, number: u64, write: &Replay) -> io::Result<u64> {
        let (frames, bytes) = ship::encode(&mut self.blocks, database, number, write)?;
        self.frames += frames;
        self.bytes += bytes;
        Ok(self.bytes)
    }

    pub(super) fn finish(self) -> io::Result<Spill> {
        Spill::finish(self.blocks, (self.frames, self.bytes))
    }
}

/// Buffer at most one plaintext block. A flush between protocol frames
/// does not end a block, so every block except the last has fixed width.
struct Blocks {
    file: File,
    key: DataKey,
    pending: Vec<u8>,
    length: u64,
}

fn failed(error: impl std::fmt::Display) -> PersistError {
    PersistError::engine("replica scratch", error)
}

impl Blocks {
    fn new() -> io::Result<Self> {
        Ok(Self {
            file: file::scratch::open(u128::from_be_bytes(codec::random::array()))?,
            key: DataKey::generate(),
            pending: Vec::new(),
            length: 0,
        })
    }

    fn last(&mut self) -> io::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let sealed = self
            .key
            .seal(&self.length.to_be_bytes(), &self.pending)
            .map_err(io::Error::other)?;
        self.file.write_all(&sealed)?;
        self.length += self.pending.len() as u64;
        self.pending.clear();
        Ok(())
    }
}

impl Write for Blocks {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let n = data.len().min(WINDOW - self.pending.len());
        self.pending.extend_from_slice(&data[..n]);
        if self.pending.len() == WINDOW {
            self.last()?;
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

struct Reader<'a> {
    spill: &'a Spill,
    offset: u64,
    block: Cursor<Vec<u8>>,
}

impl Read for Reader<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let n = self.block.read(out)?;
        if n != 0 || self.offset == self.spill.length {
            return Ok(n);
        }
        let bytes = self.spill.block(self.offset).inspect_err(|_| {
            self.spill.failed.store(true, Ordering::Release);
        })?;
        self.offset += bytes.len() as u64;
        self.block = Cursor::new(bytes);
        self.block.read(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn truncated_replay_stops_before_emitting_the_damaged_block() {
        let write = Replay::Rows(Arc::from([(vec![1], Some(vec![2]))]));
        let spill = Spill::save(0, 1, &write).expect("stored");
        spill.file.locked().set_len(0).expect("truncate");
        let mut output = [55; 8];
        assert!(spill.reader().read(&mut output).is_err());
        assert_eq!(output, [55; 8]);
        assert!(!spill.available());
    }
}
