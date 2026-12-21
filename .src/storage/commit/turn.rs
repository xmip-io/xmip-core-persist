//! The Work Process transition and its audit entries share one writer
//! stage. A stale claim or instance never reserves an audit sequence number.

use super::{Batch, Done, Op, SEQUENCE, Writer, malformed};
use crate::storage::{AuditEntry, Turn};
use crate::{Engine, PersistError};

pub(crate) const OUTPUT: &str = "turn-output";

pub(crate) fn head(location: &str) -> Vec<u8> {
    format!("turn-head/{location}").into_bytes()
}

pub(crate) fn key(location: &str, number: u64) -> Vec<u8> {
    let mut key = location.as_bytes().to_vec();
    key.extend(number.to_be_bytes());
    key
}

impl<R: Engine> Writer<R> {
    pub(super) fn turn(
        &mut self,
        mut turn: Turn,
        now: i128,
        batch: &mut Batch<'_>,
    ) -> Result<bool, PersistError> {
        let records = std::mem::take(&mut turn.audit);
        if !super::super::instance::turn(&self.store, batch, turn, now)? {
            return Ok(false);
        }
        for entry in records {
            self.enqueue(&entry, batch)?;
            self.decide(Op::Audit(Box::new(entry)), now, batch)?;
        }
        Ok(true)
    }

    fn position(&self, batch: &Batch<'_>, key: &[u8]) -> Result<u64, PersistError> {
        let Some(bytes) = batch.read(&self.store, SEQUENCE, key)? else {
            return Ok(0);
        };
        Ok(u64::from_be_bytes(
            *bytes
                .as_array()
                .ok_or_else(|| malformed("invalid summary position"))?,
        ))
    }

    fn enqueue(&self, entry: &AuditEntry, batch: &mut Batch<'_>) -> Result<(), PersistError> {
        let Some(location) = entry.facts.location.as_deref() else {
            return Ok(());
        };
        let tail = format!("turn-tail/{location}").into_bytes();
        let number = self.position(batch, &tail)?;
        let mut row = entry.id.value().to_be_bytes().to_vec();
        row.extend_from_slice(&entry.body);
        batch.put(OUTPUT, key(location, number), Some(row));
        batch.put(SEQUENCE, tail, Some((number + 1).to_be_bytes().to_vec()));
        Ok(())
    }

    pub(super) fn delivered(
        &self,
        location: &str,
        id: u128,
        batch: &mut Batch<'_>,
    ) -> Result<Done, PersistError> {
        let head = head(location);
        let number = self.position(batch, &head)?;
        let key = key(location, number);
        let matches = batch.inspect(&self.store, OUTPUT, &key, |row| {
            row.starts_with(&id.to_be_bytes())
        })?;
        if matches != Some(true) {
            return Ok(Done::Yes(false));
        }
        batch.put(OUTPUT, key, None);
        batch.put(SEQUENCE, head, Some((number + 1).to_be_bytes().to_vec()));
        Ok(Done::Yes(true))
    }
}
