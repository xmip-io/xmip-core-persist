//! Stream and Message records read over the Storage wire.
use super::super::{MessageRecord, StreamRecord};
use super::expected::expected;
use super::{Answer, Request, StorageClient};
use crate::PersistError;
use xcore::{MessageId, StreamId};

impl StorageClient {
    pub(super) fn stream(&self, id: StreamId) -> Result<Option<StreamRecord>, PersistError> {
        expected(self.ask(&Request::ReadStream(id))?, |answer| match answer {
            Answer::Stream(record) => Ok(record),
            other => Err(other),
        })
    }
    pub(super) fn message(&self, id: MessageId) -> Result<Option<MessageRecord>, PersistError> {
        expected(
            self.ask(&Request::ReadMessage(id))?,
            |answer| match answer {
                Answer::Message(record) => Ok(record.map(|record| *record)),
                other => Err(other),
            },
        )
    }
}
