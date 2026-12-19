//! A Stream chunk read over the Storage wire.

use super::super::StreamChunk;
use super::expected::expected;
use super::{Answer, Request, StorageClient};
use crate::PersistError;
use xcore::StreamId;

impl StorageClient {
    pub(super) fn chunk(
        &self,
        stream: StreamId,
        index: u32,
    ) -> Result<Option<StreamChunk>, PersistError> {
        expected(
            self.ask(&Request::ReadChunk(stream, index))?,
            |answer| match answer {
                Answer::Chunk(chunk) => Ok(chunk),
                other => Err(other),
            },
        )
    }
}
