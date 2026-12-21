//! A preparation output occupies one directory slot until its final chunk.
//! The fixed-size state replaces a child digest. The directory owns the
//! trailing slot number, which can change when another entry is removed.
use super::super::{CHUNK, Done, STREAM, Writer};
use super::{Batch, IDLE, PUBLICATION, add, get, malformed, number, release};
use crate::storage::{StreamChunk, StreamRecord, stream::chunk_key};
use crate::{Engine, PersistError};
use codec::form::Form;
use xcore::StreamId;

const SUFFIX: &[u8] = b"prepare-chunk";

pub(super) fn is_output(key: &[u8]) -> bool {
    key.len() == 16 + SUFFIX.len() && key.ends_with(SUFFIX)
}

struct Progress {
    at: u64,
    length: u64,
    chunks: u32,
    cleaning: bool,
}

impl Progress {
    fn read(value: &[u8]) -> Result<Self, PersistError> {
        if value.len() != 40 {
            return Err(malformed("invalid preparation cursor"));
        }
        Ok(Self {
            at: number(&value[..8])?,
            length: number(&value[8..16])?,
            chunks: u32::try_from(number(&value[16..24])?)
                .map_err(|_size| malformed("invalid chunk count"))?,
            cleaning: number(&value[24..32])? != 0,
        })
    }

    fn write(&self, value: &mut [u8]) {
        value[..8].copy_from_slice(&self.at.to_be_bytes());
        value[8..16].copy_from_slice(&self.length.to_be_bytes());
        value[16..24].copy_from_slice(&u64::from(self.chunks).to_be_bytes());
        value[24..32].copy_from_slice(&u64::from(self.cleaning).to_be_bytes());
    }
}

impl<R: Engine> Writer<R> {
    pub(in crate::storage::commit) fn prepare_chunk(
        &self,
        batch: &mut Batch<'_>,
        piece: &StreamChunk,
        end: Option<StreamRecord>,
    ) -> Result<Done, PersistError> {
        let id = piece.stream.value().to_be_bytes();
        let marker = [id.as_slice(), SUFFIX].concat();
        let existing = batch.read(&self.store, PUBLICATION, &marker)?;
        let at = chunk_key(piece.stream, piece.index);
        let mut state = if let Some(value) = &existing {
            Progress::read(value)?
        } else {
            if let Some(saved) = batch.read(&self.store, STREAM, &id)? {
                let prior = StreamRecord::from_bytes(&saved)?;
                if end.is_some_and(|record| {
                    StreamRecord {
                        written_unix_nanos: prior.written_unix_nanos,
                        ..record
                    } == prior
                }) && piece.index.checked_add(1) == Some(prior.chunks)
                    && batch.read(&self.store, CHUNK, &at)? == Some(piece.bytes())
                {
                    return Ok(Done::Written);
                }
                return Err(malformed("preparation Stream already complete"));
            }
            if piece.index != 0 || end.is_some() || batch.read(&self.store, CHUNK, &at)?.is_some() {
                return Err(malformed("missing or conflicting preparation start"));
            }
            Progress {
                at: batch.timestamp(),
                length: 0,
                chunks: 0,
                cleaning: false,
            }
        };
        if state.cleaning {
            return Err(malformed("expired preparation Stream"));
        }
        if piece.index != state.chunks {
            if end.is_none()
                && piece.index.checked_add(1) == Some(state.chunks)
                && batch.read(&self.store, CHUNK, &at)? == Some(piece.bytes())
            {
                return Ok(Done::Written);
            }
            return Err(malformed("out-of-order preparation chunk"));
        }
        state.at = batch.timestamp();
        state.chunks = state
            .chunks
            .checked_add(1)
            .ok_or_else(|| malformed("too many chunks"))?;
        state.length = state
            .length
            .checked_add(piece.bytes.len() as u64)
            .ok_or_else(|| malformed("Stream length overflow"))?;
        if let Some(mut record) = end {
            if record.stream != piece.stream
                || record.chunks != state.chunks
                || record.length != state.length
            {
                return Err(malformed("preparation length or count mismatch"));
            }
            record.written_unix_nanos = state.at;
            release(&self.store, batch, marker)?;
            batch.put(STREAM, id.to_vec(), Some(record.bytes()));
        } else if let Some(mut value) = existing {
            state.write(&mut value);
            batch.put(PUBLICATION, marker, Some(value));
        } else {
            let mut value = vec![0; 32];
            state.write(&mut value);
            add(&self.store, batch, marker, value)?;
        }
        batch.put(CHUNK, at, Some(piece.bytes()));
        Ok(Done::Written)
    }

    pub(super) fn expire_output(
        &self,
        batch: &mut Batch<'_>,
        marker: &[u8],
        budget: &mut u64,
    ) -> Result<bool, PersistError> {
        let mut value = get(&self.store, batch, marker)?;
        let mut state = Progress::read(&value)?;
        if !state.cleaning && batch.timestamp().saturating_sub(state.at) < IDLE {
            *budget -= 1;
            return Ok(false);
        }
        let id = marker[..16]
            .try_into()
            .map_err(|_size| malformed("invalid preparation Stream"))?;
        let stream = StreamId::new(u128::from_be_bytes(id));
        if batch.read(&self.store, STREAM, &id)?.is_some() {
            return Err(malformed("refusing to reclaim a completed Stream"));
        }
        state.cleaning = true;
        while *budget > 0 && state.chunks > 0 {
            state.chunks -= 1;
            *budget -= 1;
            batch.put(CHUNK, chunk_key(stream, state.chunks), None);
        }
        if state.chunks == 0 {
            release(&self.store, batch, marker.to_vec())?;
            return Ok(true);
        }
        state.write(&mut value);
        batch.put(PUBLICATION, marker.to_vec(), Some(value));
        Ok(false)
    }
}

#[cfg(test)]
mod tests;
