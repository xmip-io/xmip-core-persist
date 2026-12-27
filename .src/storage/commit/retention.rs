//! How long a receipt is kept: a queue of source keys for each length of
//! time a Receive Location keeps its own (`receive_locations.limits`,
//! `receipts_kept`; open problem 698), in the same encrypted Ledger as the
//! receipts. All in one queue are kept as long, so its first is always the
//! next to go, and nothing is searched for.
//!
//! The slot and the counter are staged with the Publication: one that failed
//! consumes neither. Each Publication retires at most [`PACE`] of its own
//! queue, more than it adds, so a queue never grows past what its time
//! holds; a queue no Publication comes to any more is retired by Storage
//! maintenance, a page at a time. No scan, and no timer.
use super::{Batch, PUBLICATION, Writer, malformed};
use crate::storage::Receipt;
use crate::storage::row::span_nanos;
use crate::{Engine, PersistError};

/// Every length of time a queue is kept for, eight bytes each.
const WINDOWS: &[u8] = b"receive/order/v2/windows";
const STATE: &[u8] = b"receive/order/v2/state/";

/// The most one Publication retires.
const PACE: usize = 2;
/// The most of one queue a maintenance retires.
const PAGE: usize = 64;

/// Whether `key` holds a queue's counters, which each Publication moves.
pub(super) fn counts(key: &[u8]) -> bool {
    key.starts_with(STATE)
}

struct Queue {
    /// How long its receipts are kept, in nanoseconds.
    window: u64,
    head: u64,
    next: u64,
}

impl Queue {
    fn key(window: u64) -> Vec<u8> {
        [STATE, &window.to_be_bytes()].concat()
    }

    fn slot(&self, position: u64) -> Vec<u8> {
        let (window, position) = (self.window.to_be_bytes(), position.to_be_bytes());
        [b"receive/slot/v2/".as_slice(), &window, &position].concat()
    }

    fn save(&self, batch: &mut Batch<'_>) {
        let state = [self.head.to_be_bytes(), self.next.to_be_bytes()].concat();
        batch.put(PUBLICATION, Self::key(self.window), Some(state));
    }
}

pub(super) fn receipt_key(source: &[u8]) -> Vec<u8> {
    [b"receive/v1/".as_slice(), source].concat()
}

impl<R: Engine> Writer<R> {
    fn receipt_queue(&self, batch: &Batch<'_>, window: u64) -> Result<Option<Queue>, PersistError> {
        let Some(state) = batch.read(&self.store, PUBLICATION, &Queue::key(window))? else {
            return Ok(None);
        };
        let invalid = || malformed("invalid Receive receipt counters");
        let (head, next) = state.split_first_chunk::<8>().ok_or_else(invalid)?;
        let head = u64::from_be_bytes(*head);
        let next = u64::from_be_bytes(next.try_into().map_err(|_size| invalid())?);
        if head > next {
            return Err(invalid());
        }
        Ok(Some(Queue { window, head, next }))
    }

    /// Keep `receipt` from now, last in the queue of those kept as long, and
    /// retire what is due at its head.
    pub(super) fn keep_receipt(
        &self,
        batch: &mut Batch<'_>,
        receipt: &Receipt,
    ) -> Result<(), PersistError> {
        let window = span_nanos(receipt.kept);
        let mut queue = if let Some(queue) = self.receipt_queue(batch, window)? {
            queue
        } else {
            let mut windows = batch
                .read(&self.store, PUBLICATION, WINDOWS)?
                .unwrap_or_default();
            windows.extend_from_slice(&window.to_be_bytes());
            batch.put(PUBLICATION, WINDOWS.to_vec(), Some(windows));
            Queue {
                window,
                head: 0,
                next: 0,
            }
        };
        self.retire(batch, &mut queue, PACE)?;
        let entry = [batch.timestamp().to_be_bytes().as_slice(), &receipt.source].concat();
        batch.put(PUBLICATION, queue.slot(queue.next), Some(entry));
        queue.next = queue
            .next
            .checked_add(1)
            .ok_or_else(|| malformed("Receive receipt sequence exhausted"))?;
        queue.save(batch);
        Ok(())
    }

    /// Retire a page of what is due in every queue: Storage maintenance,
    /// for a queue no Publication comes to any more.
    pub(super) fn retire_receipts(&self, batch: &mut Batch<'_>) -> Result<(), PersistError> {
        let windows = batch
            .read(&self.store, PUBLICATION, WINDOWS)?
            .unwrap_or_default();
        let (windows, []) = windows.as_chunks::<8>() else {
            return Err(malformed("invalid Receive receipt queues"));
        };
        for window in windows {
            let window = u64::from_be_bytes(*window);
            if let Some(mut queue) = self.receipt_queue(batch, window)?
                && self.retire(batch, &mut queue, PAGE)?
            {
                queue.save(batch);
            }
        }
        Ok(())
    }

    /// Retire at most `most` due at the head of `queue`, and say whether any
    /// was.
    fn retire(
        &self,
        batch: &mut Batch<'_>,
        queue: &mut Queue,
        most: usize,
    ) -> Result<bool, PersistError> {
        let from = queue.head;
        let invalid = || malformed("missing or invalid Receive receipt slot");
        for _ in 0..most {
            if queue.head == queue.next {
                break;
            }
            let oldest = queue.slot(queue.head);
            let entry = batch
                .read(&self.store, PUBLICATION, &oldest)?
                .ok_or_else(invalid)?;
            let (stamp, source) = entry.split_first_chunk::<8>().ok_or_else(invalid)?;
            if source.len() != 32 {
                return Err(invalid());
            }
            if batch.timestamp().saturating_sub(u64::from_be_bytes(*stamp)) < queue.window {
                break;
            }
            batch.put(PUBLICATION, receipt_key(source), None);
            batch.put(PUBLICATION, oldest, None);
            queue.head += 1;
        }
        Ok(queue.head != from)
    }
}
