//! Preparation outputs use one slot each. Receive retains that slot until
//! publication, refusal retention, explicit discard or crash cleanup.
//! The fixed-size state replaces a child digest. The directory owns the
//! trailing slot number, which can change when another entry is removed.
use super::super::{CHUNK, Done, STREAM, Writer};
use super::{Batch, IDLE, PUBLICATION, add, get, malformed, number, release};
use crate::storage::{StreamChunk, StreamRecord, stream::chunk_key};
use crate::{Engine, PersistError};
use codec::form::Form;
use xcore::StreamId;

const SUFFIX: &[u8] = b"prepare-chunk";
const INPUT: &[u8] = b"receive-input";

fn input_key(stream: StreamId) -> Vec<u8> {
    [stream.value().to_be_bytes().as_slice(), INPUT].concat()
}

pub(super) fn is_output(key: &[u8]) -> bool {
    key.len() == 16 + SUFFIX.len() && (key.ends_with(SUFFIX) || key.ends_with(INPUT))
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
    pub(in crate::storage::commit) fn receive_input(
        &self,
        batch: &mut Batch<'_>,
        input: crate::storage::ReceiveInput,
    ) -> Result<Done, PersistError> {
        use crate::storage::ReceiveInput;
        match input {
            ReceiveInput::Append(piece, end, source) => {
                if piece.index == 0
                    && let Some(key) = source
                {
                    self.check_input(batch, &key)?;
                }
                self.prepare_chunk(batch, &piece, end, true)?;
                Ok(Done::Yes(false))
            }
            ReceiveInput::Renew(original, converted) => {
                for id in std::iter::once(original).chain(converted) {
                    let marker = input_key(id);
                    let mut value = get(&self.store, batch, &marker)?;
                    let mut state = Progress::read(&value)?;
                    if state.cleaning {
                        return Err(malformed("expired private Stream"));
                    }
                    state.at = batch.timestamp();
                    state.write(&mut value);
                    batch.put(PUBLICATION, marker, Some(value));
                }
                Ok(Done::Yes(false))
            }
            ReceiveInput::Retain(id, hash) => {
                if batch
                    .read(&self.store, PUBLICATION, &input_key(id))?
                    .is_some()
                {
                    self.commit_input(batch, id, hash)?;
                } else {
                    let bytes = batch
                        .read(&self.store, STREAM, &id.value().to_be_bytes())?
                        .ok_or_else(|| malformed("missing refused Stream"))?;
                    if StreamRecord::from_bytes(&bytes)?.digest != hash {
                        return Err(malformed("conflicting refused Stream"));
                    }
                }
                Ok(Done::Yes(false))
            }
            ReceiveInput::Reindex(parent, stream) => {
                self.reindex_child(batch, parent, stream)?;
                Ok(Done::Yes(false))
            }
            ReceiveInput::Discard(id) => {
                let marker = input_key(id);
                if batch.read(&self.store, PUBLICATION, &marker)?.is_none() {
                    return Ok(Done::Yes(false));
                }
                let mut budget = super::PAGE;
                let removed = self.clean_output(batch, &marker, &mut budget, true)?;
                Ok(Done::Yes(!removed))
            }
        }
    }

    /// Release a complete Stream to Publication or refusal retention.
    pub(in crate::storage::commit) fn commit_input(
        &self,
        batch: &mut Batch<'_>,
        stream: StreamId,
        digest: [u8; 32],
    ) -> Result<(), PersistError> {
        let marker = input_key(stream);
        let state = Progress::read(&get(&self.store, batch, &marker)?)?;
        let bytes = batch
            .read(&self.store, STREAM, &stream.value().to_be_bytes())?
            .ok_or_else(|| malformed("missing Receive Stream"))?;
        let record = StreamRecord::from_bytes(&bytes)?;
        if state.cleaning
            || record.digest != digest
            || record.chunks != state.chunks
            || record.length != state.length
        {
            return Err(malformed("incomplete or conflicting Receive Stream"));
        }
        release(&self.store, batch, marker)
    }

    pub(in crate::storage::commit) fn prepare_chunk(
        &self,
        batch: &mut Batch<'_>,
        piece: &StreamChunk,
        end: Option<StreamRecord>,
        receiving: bool,
    ) -> Result<Done, PersistError> {
        let id = piece.stream.value().to_be_bytes();
        let marker = if receiving {
            input_key(piece.stream)
        } else {
            [id.as_slice(), SUFFIX].concat()
        };
        let existing = batch.read(&self.store, PUBLICATION, &marker)?;
        let at = chunk_key(piece.stream, piece.index);
        let mut state = if let Some(value) = &existing {
            let prior = Progress::read(value)?;
            if prior.cleaning {
                return Err(malformed("expired private Stream"));
            }
            prior
        } else {
            if piece.index != 0 && receiving {
                return Err(malformed("missing Receive start"));
            }
            Progress {
                at: batch.timestamp(),
                length: 0,
                chunks: 0,
                cleaning: false,
            }
        };
        if existing.is_none() || receiving {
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
            if existing.is_none()
                && (piece.index != 0
                    || (!receiving && end.is_some())
                    || batch.read(&self.store, CHUNK, &at)?.is_some())
            {
                return Err(malformed("missing or conflicting preparation start"));
            }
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
            batch.put(STREAM, id.to_vec(), Some(record.bytes()));
        }
        if end.is_some() && !receiving {
            release(&self.store, batch, marker)?;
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
        self.clean_output(batch, marker, budget, false)
    }

    fn clean_output(
        &self,
        batch: &mut Batch<'_>,
        marker: &[u8],
        budget: &mut u64,
        discard: bool,
    ) -> Result<bool, PersistError> {
        let mut value = get(&self.store, batch, marker)?;
        let mut state = Progress::read(&value)?;
        if !discard && !state.cleaning && batch.timestamp().saturating_sub(state.at) < IDLE {
            *budget -= 1;
            return Ok(false);
        }
        let id = marker[..16]
            .try_into()
            .map_err(|_size| malformed("invalid preparation Stream"))?;
        let stream = StreamId::new(u128::from_be_bytes(id));
        if marker.ends_with(INPUT) {
            batch.put(STREAM, id.to_vec(), None);
        } else if batch.read(&self.store, STREAM, &id)?.is_some() {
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
