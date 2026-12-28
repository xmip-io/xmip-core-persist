//! How far the audit records written stand, told by the writer to the audit
//! keeper, and how far the keeper kept them, told back (open problem 719;
//! ADR-0070, amendment 2026-12-27): the write that fills a page is what wakes
//! the keeper (`super::super::embedded`), so no timer does, and nothing looks
//! again and again.
//!
//! **Kept once durable.** What is told is where the sequence stands and when
//! the batch that moved it is durable, so the keeper copies no record of a
//! write a crash could still take back.
//!
//! **Taken out with the next write.** Records kept leave the runtime database
//! in the batch the writer commits next for someone else, so they cost no
//! sync of their own and no Message waits behind one.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};

use xcore::lock::{Locked, Waited};

use super::super::durable::Durable;
use super::super::record::malformed;
use super::{AUDIT, Batch, KEPT, SEQUENCE};
use crate::{EncryptedStore, Engine, PersistError};

/// Where the audit sequence stands, and who is told as it moves.
#[derive(Debug)]
pub(crate) struct Recorded {
    stands: Mutex<Stands>,
    woken: Condvar,
    /// Every record before this number is kept, durable.
    kept: AtomicU64,
}

#[derive(Debug)]
struct Stands {
    /// The number the next audit record takes.
    next: u64,
    /// When every record before `next` is durable.
    durable: Durable,
    /// The number the keeper waits for the sequence to reach, while it waits.
    awaited: Option<u64>,
    ended: bool,
}

impl Recorded {
    /// The sequence as its node opened it, every record before `next`
    /// durable.
    pub(super) fn at(next: u64) -> Self {
        Self {
            stands: Mutex::new(Stands {
                next,
                durable: Durable::kept(),
                awaited: None,
                ended: false,
            }),
            woken: Condvar::new(),
            kept: AtomicU64::new(0),
        }
    }

    /// The records before `next` written and readable, durable once
    /// `durable` is.
    pub(super) fn written(&self, next: u64, durable: &Durable) {
        let mut stands = self.stands.locked();
        stands.next = next;
        stands.durable = durable.clone();
        let reached = stands.awaited.is_some_and(|awaited| next >= awaited);
        drop(stands);
        if reached {
            self.woken.notify_all();
        }
    }

    /// The keeper told to end: its node is no more the one to keep them.
    pub(crate) fn end(&self) {
        self.stands.locked().ended = true;
        self.woken.notify_all();
    }

    /// Whether the keeper was told to end.
    pub(crate) fn ended(&self) -> bool {
        self.stands.locked().ended
    }

    /// The number the next audit record takes, once every record before it
    /// is durable.
    ///
    /// # Errors
    ///
    /// Where the sync that was to make them durable failed.
    pub(crate) fn durable(&self) -> Result<u64, PersistError> {
        let stands = self.stands.locked();
        let (next, durable) = (stands.next, stands.durable.clone());
        drop(stands);
        durable.wait()?;
        Ok(next)
    }

    /// Wait until the next audit record takes `number` or a later one, and
    /// which; none once ended.
    pub(crate) fn reached(&self, number: u64) -> Option<u64> {
        let mut stands = self.stands.locked();
        stands.awaited = Some(number);
        while !stands.ended && stands.next < number {
            stands = self.woken.waited(stands);
        }
        stands.awaited = None;
        (!stands.ended).then_some(stands.next)
    }

    /// Every record before `number` kept in the audit database, durable: the
    /// writer takes them out with what it writes next.
    pub(crate) fn keep(&self, number: u64) {
        self.kept.fetch_max(number, Ordering::AcqRel);
    }

    /// The number every record before is kept, durable.
    pub(super) fn kept(&self) -> u64 {
        self.kept.load(Ordering::Acquire)
    }
}

/// The records still waiting before `to`, kept in the audit database, taken
/// out of the runtime database: whether there were any.
pub(super) fn taken_out<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &mut Batch<'_>,
    to: u64,
) -> Result<bool, PersistError> {
    let first = match batch.read(store, SEQUENCE, KEPT)? {
        Some(bytes) => u64::from_be_bytes(
            *bytes
                .as_array::<8>()
                .ok_or_else(|| malformed("an audit sequence that is not eight bytes"))?,
        ),
        None => 0,
    };
    if to <= first {
        return Ok(false);
    }
    for number in first..to {
        batch.put(AUDIT, number.to_be_bytes().to_vec(), None);
    }
    batch.put(SEQUENCE, KEPT.to_vec(), Some(to.to_be_bytes().to_vec()));
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn a_keeper_is_woken_by_the_write_that_reaches_its_number_and_ended_by_its_node() {
        let recorded = Arc::new(Recorded::at(3));
        assert_eq!(recorded.reached(2), Some(3), "there already");
        let waiting = Arc::clone(&recorded);
        let keeper = std::thread::spawn(move || waiting.reached(5));
        recorded.written(4, &Durable::kept());
        recorded.written(5, &Durable::kept());
        assert_eq!(keeper.join().expect("woken"), Some(5));
        let waiting = Arc::clone(&recorded);
        let keeper = std::thread::spawn(move || waiting.reached(9));
        recorded.end();
        assert_eq!(keeper.join().expect("ended"), None);
    }

    #[test]
    fn no_record_of_a_write_that_never_became_durable_is_kept() {
        let recorded = Recorded::at(0);
        let durable = Durable::pending();
        recorded.written(1, &durable);
        durable.tell(Err("the disk is full".to_string()));
        assert!(recorded.durable().is_err());
    }
}
