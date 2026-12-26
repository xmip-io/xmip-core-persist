//! One atomic write, with one reusable encryption buffer for large publications.
use super::{EncryptedStore, IndexEntry, RecordChange, Sealed};
use crate::{Engine, PageSink, PersistError};
use xcore::spent::{on_io, on_work};

#[derive(Clone, Copy)]
pub(super) struct Plan {
    room: (usize, usize),
    count: usize,
}

impl Plan {
    pub(super) fn new(changes: &[RecordChange<'_>], entries: &[IndexEntry]) -> Self {
        Self {
            room: Sealed::room(changes, entries),
            count: changes.len() + entries.len(),
        }
    }
}

impl<E: Engine> EncryptedStore<E> {
    pub(super) fn write_records(
        &self,
        changes: &[RecordChange<'_>],
        entries: &[IndexEntry],
        durable: bool,
    ) -> Result<(), PersistError> {
        self.write_plan(Plan::new(changes, entries), durable, |page, sink| {
            for change in changes {
                self.seal_change(page, change)?;
                sink(page)?;
            }
            for entry in entries {
                self.seal_entry(page, entry)?;
                sink(page)?;
            }
            Ok(())
        })
    }

    pub(super) fn write_plan(
        &self,
        plan: Plan,
        durable: bool,
        produce: impl FnOnce(&mut Sealed, &mut Checkpoint<'_>) -> Result<(), PersistError>,
    ) -> Result<(), PersistError> {
        self.alive()?;
        let limit = self.engine.sealed_limit();
        if plan.room.0 + plan.room.1 <= limit {
            let mut batch = Sealed::reserved(plan.room, plan.count);
            produce(&mut batch, &mut |_| Ok(()))?;
            return on_io(|| self.engine.apply_sealed(batch, durable));
        }
        let mut once = Some(produce);
        let mut source = |sink: &mut PageSink<'_>| {
            let produce = once.take().ok_or_else(|| PersistError::Failed {
                reason: "a transaction cannot read its sealed pages twice".into(),
            })?;
            // The engine calls us inside its transaction. Count sealing
            // and cache work, pausing once per page during storage I/O.
            on_work(|| {
                let mut page = Sealed::default();
                produce(&mut page, &mut |page| {
                    if page.bytes() >= limit.min(Sealed::PAGE) {
                        on_io(|| sink(page))?;
                        page.clear();
                    }
                    Ok(())
                })?;
                if page.len() != 0 {
                    on_io(|| sink(&page))?;
                }
                Ok(())
            })
        };
        on_io(|| self.engine.apply_pages(plan.count, &mut source, durable))
    }
}

type Checkpoint<'a> = dyn FnMut(&mut Sealed) -> Result<(), PersistError> + 'a;
