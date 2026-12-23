//! Compare a bounded, ordered range of sealed records. Only the authoritative
//! keys and digests travel for matching records. No database lock is held
//! while the peer replies. The durable Copying marker protects partial work.
use super::{DATA_KEY, LAST, OWN, STANDING, StandbyError, StorageNode};
use crate::Entry;
use codec::digest::sha256;
use std::collections::VecDeque;

#[derive(Default)]
pub(super) struct Comparison {
    database: usize,
    first: Vec<u8>,
    requested: VecDeque<Entry>,
    ended: bool,
}

impl Comparison {
    pub(super) fn inventory(
        &mut self,
        node: &StorageNode,
        database: u8,
        entries: Vec<Entry>,
    ) -> Result<Vec<u8>, StandbyError> {
        if self.database >= DATABASES
            || self.ended
            || !self.requested.is_empty()
            || self.database != usize::from(database)
            || entries.windows(2).any(|pair| pair[0].0 >= pair[1].0)
            || entries.iter().any(|(key, digest)| {
                key.starts_with(OWN)
                    || key < &self.first
                    || key.as_slice() > LAST.as_slice()
                    || digest.len() != 32
            })
        {
            return Err(StandbyError::CutShort);
        }
        let engine = &node.engines[self.database];
        let last = entries
            .last()
            .map_or(LAST.as_slice(), |entry| entry.0.as_slice());
        let mut needed = vec![1; entries.len()];
        while self.first.as_slice() <= last {
            if node.stopping() {
                return Err(StandbyError::CutShort);
            }
            let page = engine.copy_page(&self.first, last, PAGE, super::super::ship::TURN)?;
            let Some((end, _)) = page.last() else { break };
            let mut gone = Vec::new();
            for (key, value) in &page {
                if key == DATA_KEY || STANDING.contains(&key.as_slice()) {
                    continue;
                }
                match entries.binary_search_by(|entry| entry.0.cmp(key)) {
                    Ok(i) if entries[i].1 == sha256(value) => needed[i] = 0,
                    Ok(_) => (),
                    Err(_) => gone.push((key.as_slice(), None)),
                }
            }
            if !gone.is_empty() {
                engine.apply_deferred(&gone)?;
            }
            self.first = [end.as_slice(), &[0]].concat();
        }
        self.ended = entries.is_empty();
        self.first = [last, &[0]].concat();
        self.requested.extend(
            entries
                .into_iter()
                .zip(&needed)
                .filter_map(|(entry, &want)| (want == 1).then_some(entry)),
        );
        Ok(needed)
    }

    pub(super) fn accept(&mut self, database: u8, entries: &[Entry]) -> Result<(), StandbyError> {
        if self.database != usize::from(database) || self.ended {
            return Err(StandbyError::CutShort);
        }
        for (key, value) in entries {
            let Some((expected, digest)) = self.requested.pop_front() else {
                return Err(StandbyError::CutShort);
            };
            if *key != expected || digest != sha256(value) {
                return Err(StandbyError::CutShort);
            }
        }
        Ok(())
    }

    pub(super) fn finish(&mut self, database: u8) -> Result<(), StandbyError> {
        if !self.ended || !self.requested.is_empty() || self.database != usize::from(database) {
            return Err(StandbyError::CutShort);
        }
        self.first.clear();
        self.ended = false;
        self.database += 1;
        Ok(())
    }
}

use super::{BorrowedChange, DATABASES, DataKey, PAGE, PersistError};

impl StorageNode {
    // Rewrap the primary's keys locally. Only an initial or legacy copy
    // needs to erase the database before installing entries.
    pub(super) fn prepare_snapshot(
        &self,
        keys: &[Vec<u8>],
        incremental: bool,
    ) -> Result<(), PersistError> {
        if keys.len() != DATABASES {
            return Err(PersistError::Failed {
                reason: format!("a whole copy handed {} data keys", keys.len()),
            });
        }
        for (engine, key) in self.engines.iter().zip(keys) {
            let mut first = Vec::new();
            if !incremental {
                loop {
                    if self.stopping() {
                        return Err(PersistError::Failed {
                            reason: "the wipe stopped: this Storage node is stopping".to_string(),
                        });
                    }
                    let page = engine.scan_keys(&first, &LAST, PAGE)?;
                    let Some(last) = page.last() else {
                        break;
                    };
                    first = [last.as_slice(), &[0]].concat();
                    let gone: Vec<BorrowedChange<'_>> = page
                        .iter()
                        .filter(|key| !STANDING.contains(&key.as_slice()))
                        .map(|key| (key.as_slice(), None))
                        .collect();
                    if !gone.is_empty() {
                        engine.apply_deferred(&gone)?;
                    }
                }
            }
            let wrapped = self.keys.wrap(&self.kek, &DataKey::taken(key)?)?;
            engine.write(DATA_KEY, &wrapped)?;
        }
        Ok(())
    }
}
