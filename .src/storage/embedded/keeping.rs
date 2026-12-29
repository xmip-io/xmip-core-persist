//! The audit keeper at work for as long as its Storage node is the one to
//! write (open problem 719; ADR-0070, amendment 2026-12-27): on a thread of
//! its own, beside the operations served, it waits until a whole page of
//! records does, told by the write that fills it
//! (`super::super::commit::recorded`), and keeps the page (`super::keeper`).
//! No timer wakes it.
//!
//! **Fewer than a page wait where they were written**, durable there, until
//! others fill it: kept one by one, each would cost the storage a sync that
//! the Messages under way wait behind, 9 ms a file on the slowest computer it
//! was measured on. Who reads the audit reads both databases.
//!
//! **What fails is told, and tried again at the next record written.** The
//! records stay where they were written meanwhile, each still read by who
//! checks the audit ([`Embedded::written_audit`]); none is passed over.
//!
//! **Each page kept has the audit past its retention window archived**, where
//! the node was given an archive (`super::archiving`).

use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use xcore::lock::Locked;
use xcore::told::{joined, told};

use super::super::commit::Recorded;
use super::Embedded;
use super::keeper::PAGE;
use crate::{Engine, PersistError};

/// A lone Storage node's audit keeper, ended by [`AuditKeeper::stop`];
/// dropped, it is asked to end and waited for by none.
#[derive(Debug)]
pub struct AuditKeeper {
    recorded: Arc<Recorded>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl AuditKeeper {
    /// Ended once the page under way is kept: what waits then is kept once
    /// its node is started again. Once is enough.
    pub fn stop(&self) {
        self.recorded.end();
        let thread = self.thread.locked().take();
        if let Some(thread) = thread {
            joined(thread, "a Storage node's audit keeper").unwrap_or_default();
        }
    }
}

impl Drop for AuditKeeper {
    fn drop(&mut self) {
        self.recorded.end();
    }
}

impl<R: Engine + 'static, A: Engine + 'static> Embedded<R, A> {
    /// This node's audit records kept as each page of them is written, each
    /// body in chunks of `chunk` bytes, until the keeper answered is stopped: for a
    /// Storage node that is the only one. One of several keeps them while it
    /// is the primary (`super::super::standby`).
    ///
    /// # Errors
    ///
    /// Where its thread cannot be started.
    pub fn keep_audit_pages(self: &Arc<Self>, chunk: usize) -> Result<AuditKeeper, PersistError> {
        let node = Arc::clone(self);
        let thread = std::thread::Builder::new()
            .name("xmip-storage-audit".to_string())
            .spawn(move || {
                let mut said = String::new();
                node.keep_pages(
                    chunk,
                    || Some(()),
                    |error| {
                        let why = error.to_string();
                        if why != said {
                            told(Err::<(), _>(&why), "audit records kept").unwrap_or_default();
                            said = why;
                        }
                        false
                    },
                );
            })
            .map_err(|error| PersistError::engine("xmip-storage", error))?;
        Ok(AuditKeeper {
            recorded: Arc::clone(&self.committer.recorded),
            thread: Mutex::new(Some(thread)),
        })
    }

    /// Every audit record kept as its page is full, until ended: each page
    /// under a loan of `lend`, which lends none once its node is to write no
    /// more, and each failure handed to `failed`, which says whether to go
    /// on at once — else it is tried again at the next record written.
    pub(in crate::storage) fn keep_pages<L>(
        &self,
        chunk: usize,
        lend: impl Fn() -> Option<L>,
        mut failed: impl FnMut(&PersistError) -> bool,
    ) {
        let recorded = &self.committer.recorded;
        let page = u64::from(PAGE);
        let mut full = *self.keeping.locked() + page;
        while let Some(next) = recorded.reached(full) {
            let Some(under_way) = lend() else {
                return;
            };
            let kept = self.page_kept(PAGE, chunk).and_then(|kept| {
                self.archive_pages(|| !recorded.ended())?;
                Ok(kept)
            });
            drop(under_way);
            full = match kept {
                Err(error) if !failed(&error) => next + 1,
                _ => *self.keeping.locked() + page,
            };
        }
    }
}

#[cfg(test)]
mod tests;
