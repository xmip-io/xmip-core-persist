//! Share ordinary writes in memory and oversized writes by file handle.
//! Readers keep their source alive even after it leaves the replay window.
mod catch_up;
pub(super) use catch_up::CatchUp;
mod file;
pub(super) use file::Spill;
#[cfg(test)]
mod tests;

use super::copies::Behind;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use crate::{BorrowedChange, Change, Sealed};

struct Retained {
    number: u64,
    bytes: usize,
    write: Stored,
}

#[derive(Clone)]
pub(super) enum Stored {
    Memory(Replay),
    File(Arc<Spill>),
}

impl Stored {
    fn retain(database: usize, number: u64, write: Replay, bytes: usize, most: usize) -> Self {
        // The engine has committed. A scratch failure must never turn a
        // successful commit into a retry or create a gap in its history.
        if bytes > most
            && let Ok(db) = u8::try_from(database)
            && let Some(file) = xcore::told::told(
                Spill::save(db, number, &write),
                "oversized replica write kept on disk",
            )
        {
            return Self::File(Arc::new(file));
        }
        Self::Memory(write)
    }

    pub(super) fn rows(self) -> Result<Arc<[Change]>, Behind> {
        match self {
            Self::Memory(write) => Ok(write.into_rows()),
            Self::File(file) => file.rows().map(Into::into).map_err(|_error| Behind::Past),
        }
    }
}

/// A contiguous sequence. Retain the newest write even if it alone exceeds the budget.
#[derive(Default)]
pub(super) struct Window {
    writes: VecDeque<Retained>,
    copying: Vec<catch_up::Follower>,
    bytes: usize,
}

impl Window {
    pub(super) fn push(&mut self, database: usize, number: u64, write: Stored, most: usize) {
        let (bytes, write) = match write {
            Stored::Memory(write) => {
                let bytes = write.bytes();
                (bytes, Stored::retain(database, number, write, bytes, most))
            }
            Stored::File(file) => (most.saturating_add(1), Stored::File(file)),
        };
        if bytes > most {
            if self.copying.is_empty() {
                self.writes.clear();
            } else {
                for entry in self.writes.drain(..) {
                    catch_up::evicted(&mut self.copying, database, &entry);
                }
            }
            self.bytes = 0;
        }
        self.bytes += bytes;
        self.writes.push_back(Retained {
            number,
            bytes,
            write,
        });
        while self.bytes > most && self.writes.len() > 1 {
            if let Some(oldest) = self.writes.pop_front() {
                self.bytes -= oldest.bytes;
                if !self.copying.is_empty() {
                    catch_up::evicted(&mut self.copying, database, &oldest);
                }
            }
        }
    }

    pub(super) fn first(&self) -> Option<u64> {
        let entry = self.writes.front()?;
        // A write larger than the window is always its sole occupant.
        // An unreadable file requires a new whole copy on reconnect.
        if let Stored::File(file) = &entry.write
            && !file.available()
        {
            return None;
        }
        Some(entry.number)
    }

    pub(super) fn take(
        &self,
        from: u64,
        synced: u64,
        most: usize,
    ) -> Result<Vec<(u64, Stored)>, Behind> {
        if from >= synced {
            return Ok(Vec::new());
        }
        let first = self.first().ok_or(Behind::Past)?;
        let offset = from.checked_sub(first).ok_or(Behind::Past)?;
        let start = usize::try_from(offset).map_err(|_size| Behind::Past)?;
        let mut bytes = 0_usize;
        let mut taken = Vec::new();
        for entry in self.writes.range(start..) {
            if entry.number >= synced {
                break;
            }
            // An oversized write travels alone. Do not pin it while sending
            // the tail of an earlier group.
            if !taken.is_empty() && (bytes >= most || entry.bytes > most - bytes) {
                break;
            }
            bytes += entry.bytes;
            taken.push((entry.number, entry.write.clone()));
        }
        Ok(taken)
    }
}

#[derive(Clone)]
pub(super) enum Replay {
    Rows(Arc<[Change]>),
    Packed(Arc<Sealed>),
}

pub(super) fn row_bytes(rows: &[Change]) -> usize {
    rows.iter()
        .map(|(key, value)| key.len() + value.as_ref().map_or(0, Vec::len))
        .sum()
}

impl Replay {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Rows(rows) => rows.len(),
            Self::Packed(batch) => batch.len(),
        }
    }

    pub(super) fn bytes(&self) -> usize {
        match self {
            Self::Rows(rows) => row_bytes(rows),
            Self::Packed(batch) => batch.bytes(),
        }
    }

    pub(super) fn range(
        &self,
        range: Range<usize>,
    ) -> impl ExactSizeIterator<Item = BorrowedChange<'_>> + Clone {
        range.map(|index| match self {
            Self::Rows(rows) => {
                let (key, value) = &rows[index];
                (key.as_slice(), value.as_deref())
            }
            Self::Packed(batch) => batch.change(index),
        })
    }

    // Only the existing public Copies::since interface requests owned rows.
    pub(super) fn into_rows(self) -> Arc<[Change]> {
        match self {
            Self::Rows(rows) => rows,
            Self::Packed(batch) => (0..batch.len())
                .map(|index| {
                    let (key, value) = batch.change(index);
                    (key.to_vec(), value.map(<[u8]>::to_vec))
                })
                .collect(),
        }
    }
}
