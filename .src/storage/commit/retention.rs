//! A FIFO of source keys in the same encrypted Ledger as the receipts.
//! Admission stages the slot and counter with the Publication. A failed
//! publication consumes neither. Reclamation is independent of admission,
//! so lowering the limit can drain old slots even while new work waits.
use super::{Batch, PUBLICATION, Writer, malformed};
use crate::storage::ReceiptPolicy;
use crate::{Engine, PersistError};

pub(super) const STATE: &[u8] = b"receive/order/v1/state";

#[derive(Default)]
struct Queue {
    head: u64,
    next: u64,
}

fn slot(position: u64) -> Vec<u8> {
    [b"receive/slot/".as_slice(), &position.to_be_bytes()].concat()
}

impl Queue {
    fn save(&self, batch: &mut Batch<'_>) {
        let state = [self.head.to_be_bytes(), self.next.to_be_bytes()].concat();
        batch.put(PUBLICATION, STATE.to_vec(), Some(state));
    }
}

impl<R: Engine> Writer<R> {
    fn receipt_policy(&self) -> ReceiptPolicy {
        self.receipts
            .get()
            .copied()
            .unwrap_or(ReceiptPolicy::DEFAULT)
    }

    fn receipt_queue(&self, batch: &Batch<'_>) -> Result<Queue, PersistError> {
        let Some(state) = batch.read(&self.store, PUBLICATION, STATE)? else {
            return Ok(Queue::default());
        };
        let invalid = || malformed("invalid Receive receipt counters");
        let (head, next) = state.split_first_chunk::<8>().ok_or_else(invalid)?;
        let head = u64::from_be_bytes(*head);
        let next = u64::from_be_bytes(next.try_into().map_err(|_size| invalid())?);
        if head > next {
            return Err(invalid());
        }
        Ok(Queue { head, next })
    }

    fn admit(&self, queue: &Queue) -> Result<(), PersistError> {
        let limit = self.receipt_policy().limit;
        if queue.next - queue.head >= limit as u64 {
            return Err(PersistError::Failed {
                reason: format!(
                    "Receive receipt limit {limit} reached. New identified inputs must retry. \
                     Check storage_receipt_limit and the source replay guarantee."
                ),
            });
        }
        Ok(())
    }

    /// Check the counter before storing the first chunk. Only a full Ledger
    /// needs a receipt lookup here. Publication still makes the final decision.
    pub(super) fn check_input(
        &self,
        batch: &Batch<'_>,
        source: &[u8; 32],
    ) -> Result<(), PersistError> {
        if let Err(full) = self.admit(&self.receipt_queue(batch)?) {
            let key = [b"receive/v1/".as_slice(), source].concat();
            if batch.read(&self.store, PUBLICATION, &key)?.is_none() {
                return Err(full);
            }
        }
        Ok(())
    }

    pub(super) fn reserve_receipt(
        &self,
        batch: &mut Batch<'_>,
        source: [u8; 32],
    ) -> Result<(), PersistError> {
        let mut queue = self.receipt_queue(batch)?;
        self.admit(&queue)?;
        let entry = [batch.timestamp().to_be_bytes().as_slice(), &source].concat();
        batch.put(PUBLICATION, slot(queue.next), Some(entry));
        queue.next = queue
            .next
            .checked_add(1)
            .ok_or_else(|| malformed("Receive receipt sequence exhausted"))?;
        queue.save(batch);
        Ok(())
    }

    /// Retire at most one slot per event. No scan or background timer.
    pub(super) fn expire_receipt(&self, batch: &mut Batch<'_>) -> Result<(), PersistError> {
        let Some(window) = self.receipt_policy().window else {
            return Ok(());
        };
        let mut queue = self.receipt_queue(batch)?;
        if queue.head == queue.next || window.is_zero() {
            return Ok(());
        }
        let oldest = slot(queue.head);
        let invalid = || malformed("missing or invalid Receive receipt slot");
        let entry = batch
            .read(&self.store, PUBLICATION, &oldest)?
            .ok_or_else(invalid)?;
        let (stamp, source) = entry.split_first_chunk::<8>().ok_or_else(invalid)?;
        if source.len() != 32 {
            return Err(invalid());
        }
        let age = batch.timestamp().saturating_sub(u64::from_be_bytes(*stamp));
        if u128::from(age) < window.as_nanos() {
            return Ok(());
        }
        let key = [b"receive/v1/".as_slice(), source].concat();
        batch.put(PUBLICATION, key, None);
        batch.put(PUBLICATION, oldest, None);
        queue.head += 1;
        queue.save(batch);
        Ok(())
    }
}
