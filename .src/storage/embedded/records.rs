//! The embedded node's typed point read of a runtime record, and a Xmip
//! Stream's end written.

use codec::form::Form;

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
        let written = XmipStreamRecord {
            written_unix_nanos: row::nanos(self.clock.unix_timestamp_nanos()),
            ..*stream
        };
        let key = chunk_key(last.stream, last.index);
        let id = stream.stream.value().to_be_bytes().to_vec();
        self.runtime.apply_deferred(&[
            (CHUNK, key, Some(last.bytes())),
            (STREAM, id, Some(written.bytes())),
        ])
    }
}
