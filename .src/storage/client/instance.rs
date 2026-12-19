//! An Instance resolved on the Storage node, with its dependent record read.

use super::super::InstanceRecord;
use super::expected::expected;
use super::{Answer, Request, StorageClient};
use crate::PersistError;

impl StorageClient {
    pub(super) fn instance_for(
        &self,
        correlations: &[u128],
        fallback: u128,
    ) -> Result<(u128, Option<InstanceRecord>), PersistError> {
        expected(
            self.ask(&Request::ReadInstanceFor(correlations.to_vec(), fallback))?,
            |answer| match answer {
                Answer::InstanceFor(id, record) => Ok((id, record.map(|record| *record))),
                other => Err(other),
            },
        )
    }

    pub(super) fn instance_key(&self, correlation: u128) -> Result<Option<u128>, PersistError> {
        expected(
            self.ask(&Request::ReadInstanceKey(correlation))?,
            |answer| match answer {
                Answer::Records(found) => Ok(found.first().copied()),
                other => Err(other),
            },
        )
    }
}
