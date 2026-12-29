//! What a stopping Storage node has synced and kept before it lets go.

use super::super::StorageNode;
use super::super::position::position;
use crate::borrowed;

impl StorageNode {
    /// Each database synced where it holds a write not synced yet: whether
    /// every one is.
    pub(super) fn synced_all(&self) -> bool {
        self.engines.iter().enumerate().all(|(at, engine)| {
            self.copies.all_synced(at) || self.copies.sync(at, engine.as_ref()).is_ok()
        })
    }

    /// A primary stopped in order, every write synced: the position of each
    /// database kept again, durable, as far as it numbered its writes, so
    /// started again it follows its successor on from there. One killed
    /// keeps none, and is copied whole (`super::finding`, `promote`).
    pub(super) fn keep_positions(&self) {
        let history = self.copies.history();
        for (engine, next) in self.engines.iter().zip(self.copies.next()) {
            if engine.apply(&borrowed(&[position(history, next)])).is_err() {
                return;
            }
        }
    }
}
