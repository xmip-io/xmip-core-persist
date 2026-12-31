//! Stream and Message records read over the Storage wire.
use super::super::{XmipMessageRecord, XmipStreamRecord};
use super::expected::expected;
use super::{Answer, Request, StorageClient};
use crate::PersistError;
use xcore::{XmipMessageId, XmipStreamId};

impl StorageClient {
    pub(super) fn stream(
        &self,
        id: XmipStreamId,
    ) -> Result<Option<XmipStreamRecord>, PersistError> {
        expected(self.ask(&Request::ReadStream(id))?, |answer| match answer {
            Answer::Stream(record) => Ok(record),
            other => Err(other),
        })
    }
    pub(super) fn message(
        &self,
        id: XmipMessageId,
    ) -> Result<Option<XmipMessageRecord>, PersistError> {
        expected(
            self.ask(&Request::ReadMessage(id))?,
            |answer| match answer {
                Answer::Message(record) => Ok(record.map(|record| *record)),
                other => Err(other),
            },
        )
    }
}
