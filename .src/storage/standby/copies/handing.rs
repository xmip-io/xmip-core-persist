//! What a standby is handed of the writes kept (`super`): those synced from
//! where it is, or why it cannot go on from there.

use std::sync::atomic::Ordering;

use super::super::replay::{CatchUp, Stored};
use super::{Behind, Copies, Copy, DATABASES};

impl Copies {
    /// The writes of `database` from the number `from` on that are synced,
    /// up to `most` bytes but at least one where there is one.
    ///
    /// # Errors
    ///
    /// [`Behind::Past`] where what follows `from` is no longer kept.
    pub fn since(&self, database: usize, from: u64, most: usize) -> Result<Vec<Copy>, Behind> {
        let writes = self.replay(database, from, most)?;
        writes
            .into_iter()
            .map(|(number, write)| Ok((number, write.rows()?)))
            .collect()
    }

    /// Register the starting position before reading the first page.
    pub(in crate::storage::standby) fn protect(&self, database: usize) -> (u64, CatchUp) {
        let mut kept = self.kept(database);
        let next = kept.next;
        (next, kept.window.protect(next))
    }

    /// The writes of `database` a standby is handed next, from `from` on; at
    /// once none where none is synced, a write under way not waited for.
    pub(in crate::storage::standby) fn shipping(
        &self,
        database: usize,
        from: u64,
        guard: &mut Option<CatchUp>,
    ) -> Result<Vec<(u64, Stored)>, Behind> {
        if guard.is_none() && from == self.stands[database].synced.load(Ordering::SeqCst) {
            return Ok(Vec::new());
        }
        let kept = self.kept(database);
        kept.window.shipping(guard, from, kept.synced, kept.next)
    }

    pub(in crate::storage::standby) fn replay(
        &self,
        database: usize,
        from: u64,
        most: usize,
    ) -> Result<Vec<(u64, Stored)>, Behind> {
        let kept = self.kept(database);
        kept.window.take(from, kept.synced, most)
    }

    /// Whether a standby of `history` whose next writes are `next` can take
    /// this node's writes on from there.
    ///
    /// # Errors
    ///
    /// Why not, where it cannot.
    pub fn follows(&self, history: u128, next: [u64; DATABASES]) -> Result<(), Behind> {
        if history != self.history() {
            return Err(Behind::Another);
        }
        for (database, from) in next.into_iter().enumerate() {
            // The first write kept, and the number the next takes.
            let (first, last) = {
                let kept = self.kept(database);
                let first = kept.window.first().unwrap_or(kept.next);
                (first, kept.next)
            };
            if from > last {
                return Err(Behind::Another);
            }
            if from < first {
                return Err(Behind::Past);
            }
        }
        Ok(())
    }
}
