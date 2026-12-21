//! One immutable database write. Keep the original buffers while any
//! standby is sending it, even after it leaves the replay window.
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
    write: Replay,
}

/// A contiguous sequence. Retain the newest write even if it alone exceeds the budget.
#[derive(Default)]
pub(super) struct Window {
    writes: VecDeque<Retained>,
    bytes: usize,
}

impl Window {
    pub(super) fn push(&mut self, number: u64, write: Replay, most: usize) {
        let bytes = write.bytes();
        self.bytes += bytes;
        self.writes.push_back(Retained {
            number,
            bytes,
            write,
        });
        while self.bytes > most && self.writes.len() > 1 {
            if let Some(oldest) = self.writes.pop_front() {
                self.bytes -= oldest.bytes;
            }
        }
    }

    pub(super) fn first(&self) -> Option<u64> {
        self.writes.front().map(|entry| entry.number)
    }

    pub(super) fn take(
        &self,
        from: u64,
        synced: u64,
        most: usize,
    ) -> Result<Vec<(u64, Replay)>, Behind> {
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

impl Replay {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Rows(rows) => rows.len(),
            Self::Packed(batch) => batch.len(),
        }
    }

    pub(super) fn bytes(&self) -> usize {
        match self {
            Self::Rows(rows) => rows
                .iter()
                .map(|(key, value)| key.len() + value.as_ref().map_or(0, Vec::len))
                .sum(),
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
