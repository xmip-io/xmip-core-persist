//! A single writer stage for every child of a Debatch (ADR-0031).
//! The parent remembers the ordered Message identifiers. Each child's usual
//! Publication record still decides its own identity and surviving claims.

use std::collections::HashSet;
use std::sync::atomic::Ordering;

use xcore::MessageId;

use super::super::publication::{self, Decided, Publication};
use super::{Batch, Done, Op, PUBLICATION, Writer};
use crate::{Engine, PersistError};

impl<R: Engine> Writer<R> {
    pub(super) fn publish_batch(
        &mut self,
        parent: MessageId,
        children: Vec<Publication>,
        now: i128,
        batch: &mut Batch<'_>,
    ) -> Result<Done, PersistError> {
        let conflict = |why: &str| PersistError::Failed {
            reason: format!("Debatch of {parent}: {why}"),
        };
        if children.is_empty() {
            return Err(conflict("no child Messages to publish"));
        }
        // A 17-byte key cannot alias a 16-byte single Publication key.
        let mut key = parent.value().to_be_bytes().to_vec();
        key.push(1);
        let mut ordered = Vec::with_capacity(children.len() * 16);
        let mut messages = HashSet::with_capacity(children.len());
        let mut journeys = HashSet::new();
        for child in &children {
            let id = child.message.message;
            if id == parent || !messages.insert(id) {
                return Err(conflict("a Message identifier was reused"));
            }
            if child.journeys.iter().any(|j| !journeys.insert(j.journey)) {
                return Err(conflict("a Journey identifier was reused"));
            }
            ordered.extend_from_slice(&id.value().to_be_bytes());
        }
        let previous = batch.read(&self.store, PUBLICATION, &key)?;
        let retry = previous.is_some();
        if let Some(ids) = previous
            && ids != ordered
        {
            return Err(conflict("the published children or their order changed"));
        }
        let instant = (now, self.epoch.load(Ordering::Acquire));
        let mut claims = Vec::new();
        for child in children {
            match publication::decide(&self.store, batch, child, instant)? {
                Decided::Before(held) if retry => claims.extend(held),
                Decided::Now(held, audit) if !retry => {
                    self.decide(Op::Audit(audit), now, batch)?;
                    claims.extend(held);
                }
                _ => {
                    return Err(conflict(
                        "the parent and child publication records disagree",
                    ));
                }
            }
        }
        if !retry {
            batch.put(PUBLICATION, key, Some(ordered));
        }
        Ok(Done::Claims(claims))
    }
}

#[cfg(test)]
mod tests;
