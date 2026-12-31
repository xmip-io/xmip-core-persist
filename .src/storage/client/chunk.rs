//! A Stream chunk read over the Storage wire.

use super::super::XmipStreamChunk;
use super::expected::expected;
use super::{Answer, Request, StorageClient};
use crate::PersistError;
use xcore::XmipStreamId;

impl StorageClient {
    pub(super) fn chunk(
        &self,
        stream: XmipStreamId,
        index: u32,
    ) -> Result<Option<XmipStreamChunk>, PersistError> {
        expected(
            self.ask(&Request::ReadChunk(stream, index))?,
            |answer| match answer {
                Answer::Chunk(chunk) => Ok(chunk),
                other => Err(other),
            },
        )
    }
}
