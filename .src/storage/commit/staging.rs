//! Private Streams have a dense directory because encrypted keys cannot be enumerated.
//! The last entry fills a vacated slot. The marker, directory and payload always change
//! in the same writer decision. Parent activity protects even the first child of a long batch.
use super::{Batch, PUBLICATION, malformed};
use crate::{EncryptedStore, Engine, PersistError};
use xcore::XmipMessageId;

mod output;

const COUNT: &[u8] = b"private-count";
const CURSOR: &[u8] = b"private-cursor";
const PAGE: u64 = 64;
const IDLE: u64 = crate::storage::PRIVATE_IDLE.as_secs() * 1_000_000_000;

fn number(bytes: &[u8]) -> Result<u64, PersistError> {
    Ok(u64::from_be_bytes(
        bytes
            .try_into()
            .map_err(|_size| malformed("invalid staging counter"))?,
    ))
}

fn slot(index: u64) -> Vec<u8> {
    [b"s".as_slice(), &index.to_be_bytes()].concat()
}

fn lease(parent: &[u8]) -> Vec<u8> {
    [b"at", parent].concat()
}

fn get<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &Batch<'_>,
    key: &[u8],
) -> Result<Vec<u8>, PersistError> {
    batch
        .read(store, PUBLICATION, key)?
        .ok_or_else(|| malformed("missing staging entry"))
}

fn count<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &Batch<'_>,
    key: &[u8],
) -> Result<u64, PersistError> {
    batch
        .read(store, PUBLICATION, key)?
        .map_or(Ok(0), |v| number(&v))
}

fn put(batch: &mut Batch<'_>, key: &[u8], value: u64) {
    batch.put(
        PUBLICATION,
        key.to_vec(),
        (value != 0).then(|| value.to_be_bytes().to_vec()),
    );
}

fn activity<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &Batch<'_>,
    key: &[u8],
) -> Result<(u64, u64), PersistError> {
    match batch.read(store, PUBLICATION, key)? {
        None => Ok((0, 0)),
        Some(v) if v.len() == 16 => Ok((number(&v[..8])?, number(&v[8..])?)),
        _ => Err(malformed("invalid staging lease")),
    }
}

fn stamp(batch: &mut Batch<'_>, key: Vec<u8>, time: u64, n: u64) {
    batch.put(
        PUBLICATION,
        key,
        (n != 0).then(|| [time.to_be_bytes(), n.to_be_bytes()].concat()),
    );
}

pub(super) fn renew<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &mut Batch<'_>,
    parent: XmipMessageId,
) -> Result<super::Done, PersistError> {
    let key = lease(&parent.value().to_be_bytes());
    let (_, n) = activity(store, batch, &key)?;
    if n == 0 {
        return Err(malformed("no staged children to renew"));
    }
    stamp(batch, key, batch.timestamp(), n);
    Ok(super::Done::Written)
}

pub(super) fn add<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &mut Batch<'_>,
    marker: Vec<u8>,
    mut digest: Vec<u8>,
) -> Result<(), PersistError> {
    let index = count(store, batch, COUNT)?;
    let key = lease(&marker[..16]);
    let (_, n) = activity(store, batch, &key)?;
    put(
        batch,
        COUNT,
        index
            .checked_add(1)
            .ok_or_else(|| malformed("staging directory full"))?,
    );
    stamp(
        batch,
        key,
        batch.timestamp(),
        n.checked_add(1)
            .ok_or_else(|| malformed("too many children"))?,
    );
    digest.extend_from_slice(&index.to_be_bytes());
    batch.put(PUBLICATION, slot(index), Some(marker.clone()));
    batch.put(PUBLICATION, marker, Some(digest));
    Ok(())
}

pub(crate) fn release<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &mut Batch<'_>,
    marker: Vec<u8>,
) -> Result<(), PersistError> {
    if batch
        .read(store, PUBLICATION, &super::spool::owner(&marker))?
        .is_some()
    {
        return Err(malformed("child reserved for paged publication"));
    }
    let record = get(store, batch, &marker)?;
    // Earlier writers stored only the digest.
    if record.len() != 32 {
        let index = number(
            record
                .get(32..)
                .ok_or_else(|| malformed("short staging marker"))?,
        )?;
        let last = count(store, batch, COUNT)?
            .checked_sub(1)
            .ok_or_else(|| malformed("empty staging directory"))?;
        if index > last || get(store, batch, &slot(index))? != marker {
            return Err(malformed("wrong staging slot"));
        }
        if index != last {
            let moved = get(store, batch, &slot(last))?;
            let mut value = get(store, batch, &moved)?;
            if value.len() != 40 || number(&value[32..])? != last {
                return Err(malformed("wrong staging tail"));
            }
            value[32..].copy_from_slice(&index.to_be_bytes());
            batch.put(PUBLICATION, slot(index), Some(moved.clone()));
            batch.put(PUBLICATION, moved, Some(value));
        }
        batch.put(PUBLICATION, slot(last), None);
        put(batch, COUNT, last);
        let key = lease(&marker[..16]);
        let (at, n) = activity(store, batch, &key)?;
        stamp(
            batch,
            key,
            at,
            n.checked_sub(1)
                .ok_or_else(|| malformed("missing staging lease"))?,
        );
    }
    batch.put(PUBLICATION, marker, None);
    Ok(())
}

impl<R: Engine> super::Writer<R> {
    /// Legacy child markers contained only the digest. A known pair from
    /// recovery or a retry lets us reconstruct its slot without scanning
    /// encrypted keys. Start a fresh lease and leave sealed plans alone.
    pub(super) fn reindex_child(
        &self,
        batch: &mut Batch<'_>,
        parent: XmipMessageId,
        stream: xcore::XmipStreamId,
    ) -> Result<(), PersistError> {
        use crate::storage::{XmipStreamDigest, XmipStreamRecord};
        use codec::form::Form;
        let marker = super::debatch::private(parent, stream.value());
        let Some(digest) = batch.read(&self.store, PUBLICATION, &marker)? else {
            return Ok(());
        };
        if digest.len() == 40
            || batch
                .read(&self.store, PUBLICATION, &super::spool::owner(&marker))?
                .is_some()
            || matches!(self.has_publication(batch, parent)?, super::Done::Yes(true))
        {
            return Ok(());
        }
        let record = batch
            .read(&self.store, super::STREAM, &stream.value().to_be_bytes())?
            .ok_or_else(|| malformed("missing private child"))?;
        let record = XmipStreamRecord::from_bytes(&record)?;
        if record.stream != stream || record.chunks != 1 || digest != record.digest {
            return Err(malformed("inconsistent private child"));
        }
        let key = crate::storage::stream::chunk_key(stream, 0);
        let valid = batch.inspect(&self.store, super::CHUNK, &key, |stored| {
            use crate::storage::XmipStreamChunk;
            let Ok(chunk) = XmipStreamChunk::from_bytes(stored) else {
                return false;
            };
            let mut actual = XmipStreamDigest::default();
            actual.update(&chunk.bytes);
            chunk.stream == stream
                && chunk.index == 0
                && chunk.bytes.len() as u64 == record.length
                && actual.finish() == record.digest
        })?;
        if valid != Some(true) {
            return Err(malformed("inconsistent private chunk"));
        }
        add(&self.store, batch, marker, digest)
    }

    pub(super) fn sweep(&self, batch: &mut Batch<'_>) -> Result<(), PersistError> {
        let mut size = count(&self.store, batch, COUNT)?;
        if size == 0 {
            return Ok(());
        }
        let mut index = count(&self.store, batch, CURSOR)?;
        if index >= size {
            index = 0;
        }
        // When the cursor starts near the tail, use the rest of the page at the head.
        let mut budget = PAGE;
        for _ in 0..PAGE.min(size) {
            if budget == 0 {
                break;
            }
            if index >= size {
                index = 0;
            }
            let key = get(&self.store, batch, &slot(index))?;
            if output::is_output(&key) {
                if self.expire_output(batch, &key, &mut budget)? {
                    size -= 1;
                } else {
                    index += 1;
                }
                continue;
            }
            budget -= 1;
            let pair: [u8; 32] = key
                .try_into()
                .map_err(|_size| malformed("invalid staging slot"))?;
            let (at, n) = activity(&self.store, batch, &lease(&pair[..16]))?;
            if n == 0 {
                return Err(malformed("missing staging lease"));
            }
            if batch.timestamp().saturating_sub(at) >= IDLE {
                let id = |b: &[u8]| {
                    b.try_into()
                        .map(u128::from_be_bytes)
                        .map_err(|_size| malformed("invalid staged identifier"))
                };
                if self.discard_record(
                    batch,
                    XmipMessageId::new(id(&pair[..16])?),
                    xcore::XmipStreamId::new(id(&pair[16..])?),
                )? {
                    size -= 1;
                    continue;
                }
            }
            // Sealed children still occupy their slot until their release page commits.
            index += 1;
        }
        if index >= size {
            index = 0;
        }
        if count(&self.store, batch, CURSOR)? != index {
            put(batch, CURSOR, index);
        }
        Ok(())
    }
}
