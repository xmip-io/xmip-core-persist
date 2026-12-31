//! What the one writer keeps of the records it wrote (2026-11-15): each
//! record a condition is decided on — a claim, a Journey, a queue's entry,
//! its index and its places, its places by when each is due, a holder's
//! count, the audit sequence, a failed Message's and a Dead Message Queue's
//! records, a Work Process Instance and its keys — as the last batch that
//! wrote it left it, so a batch after it reads it from here (`Batch::before`),
//! neither from the engine nor decrypted again. A Message's hand-on reads
//! nothing from the store that its Publication wrote. What no batch decides
//! on again is not kept: a Message, a Stream and its chunks, an audit record
//! and a Publication's own record.
//!
//! The writer updates its private cache during sealing. Only the next
//! decision can read it, after success. A refusal clears the cache.
//! The writer is the one writer of each, so what it keeps is what the store
//! holds for as long as it writes: a Storage node opened anew — restarted,
//! or a standby promoted, which copied its primary's writes beneath no
//! writer of its own — keeps none and reads each again, and a writer that
//! panicked forgets them all.
//!
//! **Its own copy, trusted** (ADR-0018, amendment 2026-11-15). A record read
//! from here is the writer's own copy of what it sealed, not authenticated
//! against the store again; every other read is, as before.
//!
//! **Bounded in bytes**, its Storage node's `[tuning] storage_writer_kept`
//! (`Embedded::keep_written`): past it the first kept is let go of first,
//! read again from the store by the next batch that asks. It replaces each
//! queue's places by when each is due, which the writer kept alone until
//! 2026-11-15, by the queue (`super::super::due`).

use std::collections::VecDeque;
use std::collections::hash_map::Entry;

use super::super::{failed, instance, origin};
use super::{
    CLAIM, DEAD, DEAD_MESSAGE, DEAD_PLACES, DUE_PLACES, HELD, HELD_JOURNEY, JOURNEY_STANDING,
    PLACES, SEQUENCE,
};
use crate::RecordChange;
use crate::encrypted_store::place::{Place, PlaceMap, place};

/// What one place kept costs beside the place and its value: its value's
/// own header and its slot's share of the map's spare room, about.
const OVERHEAD: usize = 48;

/// The records the writer keeps, by place — its bytes, as the store seals
/// it for — and the order it first kept them in.
#[derive(Debug, Default)]
pub(crate) struct Kept {
    places: PlaceMap<Option<Vec<u8>>>,
    /// Each place kept, the first kept first: what is let go of first.
    order: VecDeque<Place>,
    /// What it keeps, in bytes, as [`OVERHEAD`] counts.
    bytes: usize,
}

impl Kept {
    /// What the store holds at the place `at`, where the writer keeps it:
    /// `Some(None)` where it keeps that nothing is there.
    pub(crate) fn get(&self, at: &[u8]) -> Option<&Option<Vec<u8>>> {
        if self.places.is_empty() {
            return None;
        }
        self.places.get(at)
    }

    // The writer is exclusive until the whole transaction succeeds.
    // Evict immediately, including when a single value exceeds the budget.
    pub(super) fn consumed(&mut self, (kind, key, value): RecordChange<'static>, most: usize) {
        // The counter changes on every new identified input. Keep only
        // that hot row from the publication table within the existing budget.
        let counter = kind == super::PUBLICATION && super::retention::counts(&key);
        if most != 0 && (counter || keeps(kind)) {
            self.keep(place(kind, &key), value);
            self.trim(most);
        }
    }

    pub(super) fn trim(&mut self, most: usize) {
        while self.bytes > most {
            let Some(first) = self.order.pop_front() else {
                break;
            };
            if let Some(value) = self.places.remove(&first) {
                self.bytes -= cost(&first, value.as_ref());
            }
        }
    }

    /// Nothing kept: each read again from the store.
    pub(crate) fn forget(&mut self) {
        self.places.clear();
        self.order.clear();
        self.bytes = 0;
    }

    /// How many places it keeps.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.places.len()
    }

    /// Each place it keeps, and what it keeps there.
    #[cfg(test)]
    pub(crate) fn each(&self) -> impl Iterator<Item = (&Place, &Option<Vec<u8>>)> {
        self.places.iter()
    }

    /// `value` kept at `place`, found in the map once (2026-11-20).
    fn keep(&mut self, place: Place, value: Option<Vec<u8>>) {
        let added = cost(&place, value.as_ref());
        match self.places.entry(place) {
            Entry::Occupied(mut kept) => {
                self.bytes = self.bytes - cost(kept.key(), kept.get().as_ref()) + added;
                kept.insert(value);
            }
            Entry::Vacant(vacant) => {
                self.bytes += added;
                self.order.push_back(vacant.key().clone());
                vacant.insert(value);
            }
        }
    }
}

/// Whether the writer keeps records of `kind`: those a later batch decides
/// a condition on.
pub(super) fn keeps(kind: &str) -> bool {
    let queue = |kinds: super::super::queue::Kinds| [kinds.entry, kinds.by, kinds.places];
    [
        CLAIM,
        JOURNEY_STANDING,
        HELD,
        HELD_JOURNEY,
        PLACES,
        DUE_PLACES,
        origin::ORIGIN,
        SEQUENCE,
        DEAD,
        DEAD_MESSAGE,
        DEAD_PLACES,
        instance::INSTANCE,
        instance::INSTANCE_KEY,
        super::super::lifecycle::kept::LIFE,
        super::super::lifecycle::kept::POPULATION,
        super::super::lifecycle::kept::COMPLETIONS,
    ]
    .into_iter()
    .chain(queue(failed::KINDS))
    .any(|kept| kept == kind)
}

/// What keeping `value` at `place` costs, in bytes: the place twice, in
/// the map and in the order, as each holds it inline, with what a long one
/// spills to the heap; the room its value was written in, which may be
/// more than it holds (`Form::capacity`); and [`OVERHEAD`] (2026-11-17).
fn cost(place: &Place, value: Option<&Vec<u8>>) -> usize {
    let spilled = match place {
        Place::Short { .. } => 0,
        Place::Long(bytes) => bytes.capacity(),
    };
    2 * (size_of::<Place>() + spilled) + value.map_or(0, Vec::capacity) + OVERHEAD
}

#[cfg(test)]
mod tests;
