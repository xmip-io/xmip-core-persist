//! Cover the interval between a whole copy's first page and live replay.
//! Only a shipping session owns its backlog. The window holds weak references,
//! so a disconnect releases the encrypted files even on an idle primary.
use super::file::Segment;
use super::{Behind, Retained, Spill, Stored, Window};
use crate::storage::standby::ship::TURN;
use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex, Weak};
use xcore::lock::Locked;

pub(super) type Follower = Weak<Mutex<Backlog>>;
pub(in crate::storage::standby) struct CatchUp(Arc<Mutex<Backlog>>);

pub(super) struct Backlog {
    // First write still needed from the live window.
    next: u64,
    // A segment ends just before the position stored with it.
    ready: VecDeque<(u64, Arc<Spill>)>,
    pending: Option<Segment>,
}

impl Backlog {
    fn seal(&mut self) -> io::Result<()> {
        if let Some(segment) = self.pending.take() {
            self.ready
                .push_back((self.next, Arc::new(segment.finish()?)));
        }
        Ok(())
    }

    fn keep(&mut self, database: usize, entry: &Retained) -> io::Result<()> {
        if entry.number < self.next {
            return Ok(());
        }
        if entry.number != self.next {
            return Err(io::ErrorKind::InvalidData.into());
        }
        match &entry.write {
            Stored::File(file) => {
                self.seal()?;
                self.next += 1;
                self.ready.push_back((self.next, Arc::clone(file)));
            }
            Stored::Memory(write) => {
                let db = u8::try_from(database).map_err(io::Error::other)?;
                if self.pending.is_none() {
                    self.pending = Some(Segment::new()?);
                }
                if let Some(segment) = &mut self.pending {
                    let bytes = segment.append(db, entry.number, write)?;
                    self.next += 1;
                    if bytes >= TURN as u64 {
                        self.seal()?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Called under the same database lock as eviction. A scratch failure
/// invalidates this copy only. The local write has already committed.
pub(super) fn evicted(copying: &mut Vec<Follower>, database: usize, entry: &Retained) {
    copying.retain(|weak| {
        let Some(owner) = weak.upgrade() else {
            return false;
        };
        let kept = owner.locked().keep(database, entry);
        xcore::told::told(kept, "standby catch-up spill").is_some()
    });
}

impl Window {
    pub(in crate::storage::standby) fn protect(&mut self, next: u64) -> CatchUp {
        self.copying.retain(|weak| weak.strong_count() != 0);
        let owner = Arc::new(Mutex::new(Backlog {
            next,
            ready: VecDeque::new(),
            pending: None,
        }));
        self.copying.push(Arc::downgrade(&owner));
        CatchUp(owner)
    }

    /// The number returned with a segment is its last write. The frames
    /// inside it retain their original individual numbers and boundaries.
    pub(in crate::storage::standby) fn shipping(
        &self,
        guard: &mut Option<CatchUp>,
        from: u64,
        synced: u64,
        live: u64,
    ) -> Result<Vec<(u64, Stored)>, Behind> {
        let Some(cursor) = guard else {
            return self.take(from, synced, TURN);
        };
        let registration = Arc::downgrade(&cursor.0);
        if !self.copying.iter().any(|weak| weak.ptr_eq(&registration)) {
            return Err(Behind::Past);
        }
        let mut backlog = cursor.0.locked();
        if backlog.ready.is_empty() {
            backlog.seal().map_err(|_error| Behind::Past)?;
        }
        if let Some((end, _)) = backlog.ready.front() {
            // Eviction can precede sync. Never expose an unsynced suffix.
            if *end > synced {
                return Ok(Vec::new());
            }
            if let Some((end, file)) = backlog.ready.pop_front() {
                return Ok(vec![(end - 1, Stored::File(file))]);
            }
        }
        if from != backlog.next {
            return Err(Behind::Past);
        }
        let writes = self.take(from, synced, TURN)?;
        backlog.next += writes.len() as u64;
        if backlog.next == live {
            drop(backlog);
            *guard = None;
        }
        Ok(writes)
    }
}
