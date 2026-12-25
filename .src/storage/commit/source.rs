//! A broker record and its first Publication share one atomic Ledger decision.
use super::{Batch, Done, Op, PUBLICATION, Writer};
use crate::storage::SourceWrite;
use crate::{Engine, PersistError};

impl<R: Engine> Writer<R> {
    pub(super) fn receive_once(
        &mut self,
        batch: &mut Batch<'_>,
        now: i128,
        source: [u8; 32],
        digest: [u8; 32],
        input: Option<xcore::StreamId>,
        asked: SourceWrite,
    ) -> Result<Done, PersistError> {
        let key = [b"receive/v1/".as_slice(), &source].concat();
        let id = asked.message().value().to_be_bytes();
        let receipt = if let Some(original) = batch.read(&self.store, PUBLICATION, &key)? {
            if original.len() != 48 || original[..32] != digest {
                return Err(PersistError::Failed {
                    reason: "Receive source content changed or receipt invalid".into(),
                });
            }
            // On reconnect require the same durability boundary even when
            // the surviving primary already holds the receipt locally.
            if original[32..] != id {
                batch.put(PUBLICATION, key, Some(original));
                return Ok(Done::Written);
            }
            // A wire retry of the original request needs its outstanding claims.
            original
        } else {
            if let Some(stream) = input {
                self.commit_input(batch, stream, digest)?;
            }
            self.reserve_receipt(batch, source)?;
            [digest.as_slice(), &id].concat()
        };
        let op = match asked {
            SourceWrite::One(one) => Op::Publish(one),
            SourceWrite::Inline(parent, children, chunks) => {
                Op::PublishInline(parent, children, chunks)
            }
            SourceWrite::Records(parent, children, ids) => {
                Op::PublishRecords(parent, children, ids)
            }
            SourceWrite::Seal(parent, count) => Op::Seal(parent, count),
        };
        let done = match self.decide(op, now, batch)? {
            Done::Written => Done::Claims(Vec::new()),
            other => other,
        };
        batch.put(PUBLICATION, key, Some(receipt));
        Ok(done)
    }
}
