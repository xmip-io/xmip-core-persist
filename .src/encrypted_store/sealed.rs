//! A batch sealed as its engine keeps it: every engine key one after the
//! other in one buffer, every sealed value in another, and where each lies
//! — what the engine is handed, borrowed (`BorrowedChange`). Until
//! 2026-11-20 each key and each sealed value was an allocation of its own,
//! some fifty of a Message's two batches of the writer, each freed again
//! once the engine had copied them.

use secret::DataKey;

use super::{INDEX, IndexEntry, LAYOUT, RecordChange};
use crate::{BorrowedChange, PersistError};

/// The length of a record's engine key: its keyed hash.
const HASHED: usize = 32;

/// A record's identifier as an index entry's sealed value holds it.
const IDENTIFIER: usize = 16;

/// A sealer: what is sealed where its change's key is the first argument,
/// appended to the second.
pub(super) type Seal<'s> = &'s dyn Fn(&[u8], &mut Vec<u8>) -> Result<(), PersistError>;

/// A batch sealed into two buffers.
#[derive(Default)]
pub struct Sealed {
    keys: Vec<u8>,
    values: Vec<u8>,
    /// Each change starts at the preceding pair of ends. Every sealed
    /// value includes a layout mark and tag, so only a deletion leaves
    /// the value offset unchanged.
    at: Vec<(usize, usize)>,
}

impl std::fmt::Debug for Sealed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sealed")
            .field("changes", &self.len())
            .field("bytes", &self.bytes())
            .finish_non_exhaustive()
    }
}

impl Sealed {
    pub(crate) const PAGE: usize = 1024 * 1024;

    pub(super) fn room(changes: &[RecordChange<'_>], entries: &[IndexEntry]) -> (usize, usize) {
        let sealed = |length: usize| DataKey::sealed_length(LAYOUT_LENGTH + length);
        let keys = changes.len() * HASHED
            + entries
                .iter()
                .map(|(key, _)| INDEX.len() + key.len())
                .sum::<usize>();
        let values = changes
            .iter()
            .filter_map(|(_, _, value)| value.as_ref().map(|value| sealed(value.len())))
            .sum::<usize>()
            + entries
                .iter()
                .filter(|(_, record)| record.is_some())
                .count()
                * sealed(IDENTIFIER);
        (keys, values)
    }

    pub(super) fn reserved((keys, values): (usize, usize), count: usize) -> Self {
        Self {
            keys: Vec::with_capacity(keys),
            values: Vec::with_capacity(values),
            at: Vec::with_capacity(count),
        }
    }

    /// A change of the key `parts` make, one after the other, and — where
    /// `seal` is given — its value, sealed by it after the values before.
    ///
    /// # Errors
    ///
    /// The sealer's; the batch is not written then.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn with_room(changes: &[RecordChange<'_>], entries: &[IndexEntry]) -> Self {
        Self::reserved(Self::room(changes, entries), changes.len() + entries.len())
    }

    pub(super) fn clear(&mut self) {
        self.keys.clear();
        self.values.clear();
        self.at.clear();
    }

    /// Visit sealed keys and values in transaction order, including deletions.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = BorrowedChange<'_>> + Clone {
        (0..self.len()).map(|index| self.change(index))
    }

    pub(super) fn push(
        &mut self,
        parts: &[&[u8]],
        seal: Option<Seal<'_>>,
    ) -> Result<(), PersistError> {
        let start = self.keys.len();
        for part in parts {
            self.keys.extend_from_slice(part);
        }
        if let Some(seal) = seal {
            let from = self.values.len();
            seal(&self.keys[start..], &mut self.values)?;
            if self.values.len() <= from {
                return Err(PersistError::Failed {
                    reason: "a sealed value must include its layout and tag".into(),
                });
            }
        }
        self.at.push((self.keys.len(), self.values.len()));
        Ok(())
    }

    /// Whether each buffer holds as much as the room it was made with:
    /// sized right, never grown.
    #[cfg(test)]
    pub(super) fn filled(&self) -> bool {
        self.keys.len() == self.keys.capacity() && self.values.len() == self.values.capacity()
    }

    /// Each change, as the engine is handed it.
    pub(super) fn changes(&self) -> Vec<BorrowedChange<'_>> {
        (0..self.len()).map(|index| self.change(index)).collect()
    }

    pub(crate) fn change(&self, index: usize) -> BorrowedChange<'_> {
        let (key, value) = if index == 0 {
            (0, 0)
        } else {
            self.at[index - 1]
        };
        let (key_end, value_end) = self.at[index];
        let bytes = (value != value_end).then(|| &self.values[value..value_end]);
        (&self.keys[key..key_end], bytes)
    }

    pub(crate) fn len(&self) -> usize {
        self.at.len()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.keys.len() + self.values.len()
    }

    // A private key must leave no gap between the remaining ranges.
    // In the usual case nothing moves and the buffers stay untouched.
    pub(crate) fn exclude_private(&mut self) {
        let mut source = (0, 0);
        let mut kept = (0, 0);
        self.at.retain_mut(|end| {
            let (key, value) = std::mem::replace(&mut source, *end);
            if self.keys[key..end.0].starts_with(super::OWN) {
                return false;
            }
            if key != kept.0 {
                self.keys.copy_within(key..end.0, kept.0);
            }
            if value != kept.1 {
                self.values.copy_within(value..end.1, kept.1);
            }
            kept.0 += end.0 - key;
            kept.1 += end.1 - value;
            *end = kept;
            true
        });
        self.keys.truncate(kept.0);
        self.values.truncate(kept.1);
    }

    /// Apply this write atomically, borrowing the sealed fields until the engine returns.
    ///
    /// # Errors
    ///
    /// Returns the engine's write error.
    pub fn apply_to(
        &self,
        engine: &(impl crate::Engine + ?Sized),
        durable: bool,
    ) -> Result<(), PersistError> {
        let changes = self.changes();
        if durable {
            engine.apply(&changes)
        } else {
            engine.apply_deferred(&changes)
        }
    }
}

/// How long the mark of the layout a value was sealed in is (`LAYOUT`).
const LAYOUT_LENGTH: usize = [LAYOUT].len();

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_keeps_order_across_private_entries_and_consecutive_deletions() {
        let mut batch = Sealed::with_room(&[], &[]);
        let append = |key: &[u8], bytes: &mut Vec<u8>| {
            bytes.extend_from_slice(key);
            Ok(())
        };
        for (key, put) in [
            (super::super::OWN, true),
            (b"a", true),
            (b"b", false),
            (super::super::OWN, true),
            (b"c", false),
            (b"last", true),
            (super::super::OWN, false),
        ] {
            batch
                .push(&[key], put.then_some(&append as Seal<'_>))
                .expect("change");
        }
        batch.exclude_private();
        assert_eq!(batch.len(), 4);
        assert_eq!(batch.change(0), (&b"a"[..], Some(&b"a"[..])));
        assert_eq!(batch.change(1), (&b"b"[..], None));
        assert_eq!(batch.change(2), (&b"c"[..], None));
        assert_eq!(batch.change(3), (&b"last"[..], Some(&b"last"[..])));
        assert_eq!(batch.bytes(), 12);
    }
}
