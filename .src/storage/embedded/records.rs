//! The embedded node's typed point read of a runtime record, and a Xmip
//! Stream's chunks and its end written, each once.

use codec::form::Form;

use super::super::columns::Columns;
use super::super::record::malformed;
use super::super::schema::Database;
use super::{CHUNK, Embedded, STREAM, XmipStreamChunk, XmipStreamRecord, chunk_key, row};
use crate::{Engine, PersistError};

impl<R: Engine + 'static, A: Engine> Embedded<R, A> {
    pub(super) fn read<T: Form>(&self, kind: &str, key: &[u8]) -> Result<Option<T>, PersistError> {
        self.runtime
            .get(kind, key)?
            .map(|bytes| T::from_bytes(&bytes))
            .transpose()
            .map_err(PersistError::from)
    }

    /// With the last chunk, unsynced as it is: the Publication's sync makes
    /// both durable. Its time is this node's.
    pub(super) fn stream_ended(
        &self,
        last: &XmipStreamChunk,
        stream: &XmipStreamRecord,
    ) -> Result<(), PersistError> {
        let id = stream.stream.value().to_be_bytes().to_vec();
        // Asked again, it keeps the time it was written at.
        let before: Option<XmipStreamRecord> = self.read(STREAM, &id)?;
        let written = XmipStreamRecord {
            written_unix_nanos: before.map_or_else(
                || row::nanos(self.clock.unix_timestamp_nanos()),
                |before| before.written_unix_nanos,
            ),
            ..*stream
        };
        let key = chunk_key(last.stream, last.index);
        self.once(vec![
            (CHUNK, key, last.bytes()),
            (STREAM, id, written.bytes()),
        ])
    }

    /// Each of `records`, its kind, its key and what it is, written once and
    /// all together, durable with the next write that is. What is there and
    /// is the same is the write asked again after a lost answer, and stays
    /// as it is.
    ///
    /// # Errors
    ///
    /// Where another is there: a Xmip Stream is never written over.
    pub(super) fn once(
        &self,
        records: Vec<(&'static str, Vec<u8>, Vec<u8>)>,
    ) -> Result<(), PersistError> {
        let columns = Columns::of(Database::Runtime);
        let mut changes = Vec::with_capacity(records.len());
        for (kind, key, value) in records {
            match self.runtime.get(kind, &key)? {
                None => changes.push((kind, key, Some(value))),
                Some(kept) if columns.same(kind, &kept, &value)? => {}
                Some(_) => {
                    return Err(malformed(format!(
                        "a {kind} is written under {}, and is never written over",
                        codec::hex::encode(&key)
                    )));
                }
            }
        }
        if changes.is_empty() {
            return Ok(());
        }
        self.runtime.apply_deferred(&changes)
    }
}
