//! A single writer stage for every child of a Debatch (ADR-0031).
//! The parent remembers the ordered Message identifiers. Each child's usual
//! Publication record still decides its own identity and surviving claims.

use std::collections::HashSet;
use std::sync::atomic::Ordering;

use xcore::XmipMessageId;

use super::super::publication::{self, Decided, Publication};
use super::{Batch, Done, Op, PUBLICATION, Writer};
use crate::{Engine, PersistError};

pub(super) fn batch_key(parent: XmipMessageId) -> Vec<u8> {
    let mut key = parent.value().to_be_bytes().to_vec();
    key.push(1);
    key
}

impl<R: Engine> Writer<R> {
    pub(super) fn stage_record(
        &self,
        batch: &mut Batch<'_>,
        parent: XmipMessageId,
        chunk: &crate::storage::XmipStreamChunk,
        inline: bool,
    ) -> Result<Done, PersistError> {
        use super::super::stream::chunk_key;
        use crate::storage::{XmipStreamDigest, XmipStreamRecord};
        use codec::form::Form;
        let stream = chunk.stream;
        let key = stream.value().to_be_bytes();
        let marker = private(parent, stream.value());
        let mut digest = XmipStreamDigest::default();
        digest.update(&chunk.bytes);
        let record = XmipStreamRecord {
            stream,
            length: chunk.bytes.len() as u64,
            chunks: 1,
            digest: digest.finish(),
            written_unix_nanos: batch.timestamp(),
        };
        let at = chunk_key(stream, 0);
        if chunk.index != 0 {
            return Err(PersistError::Failed {
                reason: "expected a whole child record".into(),
            });
        }
        if !inline && let Some(known) = batch.read(&self.store, PUBLICATION, &marker)? {
            if !known.starts_with(&record.digest) || !matches!(known.len(), 32 | 40) {
                return Err(super::malformed("private child identity changed"));
            }
            if known.len() == 32 {
                self.reindex_child(batch, parent, stream)?;
            }
            return Ok(Done::Written);
        }
        if batch.read(&self.store, super::STREAM, &key)?.is_some()
            || batch.read(&self.store, super::CHUNK, &at)?.is_some()
        {
            return Err(PersistError::Failed {
                reason: format!("Stream {stream} already exists"),
            });
        }
        batch.put(super::CHUNK, at, Some(chunk.bytes()));
        batch.put(super::STREAM, key.to_vec(), Some(record.bytes()));
        if inline {
            // Consumed by publication or hand-on in this same atomic decision.
            batch.put(PUBLICATION, marker, Some(record.digest.to_vec()));
        } else {
            super::staging::add(&self.store, batch, marker, record.digest.to_vec())?;
        }
        Ok(Done::Written)
    }

    pub(super) fn publish_inline(
        &mut self,
        parent: XmipMessageId,
        children: Vec<Publication>,
        records: Vec<crate::storage::XmipStreamChunk>,
        now: i128,
        batch: &mut Batch<'_>,
    ) -> Result<Done, PersistError> {
        use codec::form::Form;
        let key = batch_key(parent);
        let retry = batch.read(&self.store, PUBLICATION, &key)?.is_some();
        // Drop each input payload once its encoded record belongs to the
        // pending decision. Retain only the ordered identifiers.
        let mut ids = Vec::with_capacity(records.len());
        for chunk in records {
            if retry {
                let at = super::super::stream::chunk_key(chunk.stream, 0);
                let matches = batch.inspect(&self.store, super::CHUNK, &at, |stored| {
                    stored == chunk.bytes()
                })?;
                if matches != Some(true) {
                    return Err(super::malformed("inline child changed on retry"));
                }
            } else {
                self.stage_record(batch, parent, &chunk, true)?;
            }
            ids.push(chunk.stream.value());
        }
        self.publish_batch(parent, children, Some(ids), now, batch)
    }

    pub(super) fn turn_inline(
        &mut self,
        turn: crate::storage::Turn,
        records: Vec<crate::storage::XmipStreamChunk>,
        now: i128,
        batch: &mut Batch<'_>,
    ) -> Result<Done, PersistError> {
        let parents: std::collections::HashMap<_, _> = turn
            .hand_on
            .messages
            .iter()
            .filter(|message| message.facts.created_by == "Debatch")
            .filter_map(|message| {
                Some((
                    message.facts.stream?,
                    XmipMessageId::new(message.facts.previous_message?),
                ))
            })
            .collect();
        let mut markers = Vec::with_capacity(records.len());
        for chunk in records {
            let stream = chunk.stream.value();
            let parent = *parents
                .get(&stream)
                .ok_or_else(|| super::malformed("inline child has no parent in this turn"))?;
            self.stage_record(batch, parent, &chunk, true)?;
            markers.push((parent, stream));
        }
        drop(parents);
        let accepted = self.turn(turn, now, batch)?;
        if accepted {
            for (parent, stream) in markers {
                let marker = private(parent, stream);
                if batch.read(&self.store, PUBLICATION, &marker)?.is_some() {
                    return Err(super::malformed("turn did not take its inline children"));
                }
            }
        }
        Ok(Done::Yes(accepted))
    }

    pub(super) fn discard_record(
        &self,
        batch: &mut Batch<'_>,
        parent: XmipMessageId,
        stream: xcore::XmipStreamId,
    ) -> Result<bool, PersistError> {
        let marker = private(parent, stream.value());
        if batch.read(&self.store, PUBLICATION, &marker)?.is_some() {
            if !self.cancel_prepared(batch, parent, &marker)? {
                return Ok(false);
            }
            super::staging::release(&self.store, batch, marker)?;
            batch.put(super::STREAM, stream.value().to_be_bytes().to_vec(), None);
            batch.put(
                super::CHUNK,
                super::super::stream::chunk_key(stream, 0),
                None,
            );
            return Ok(true);
        }
        Ok(false)
    }

    pub(super) fn publish_batch(
        &mut self,
        parent: XmipMessageId,
        children: Vec<Publication>,
        streams: Option<Vec<u128>>,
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
        let key = batch_key(parent);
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
        drop(messages);
        drop(journeys);
        let previous = batch.read(&self.store, PUBLICATION, &key)?;
        let retry = previous.is_some();
        if let Some(streams) = streams {
            if streams.len() != children.len() {
                return Err(conflict("each child needs its own Stream"));
            }

            ordered.push(1);
            for (id, child) in streams.into_iter().zip(&children) {
                if child.message.facts.stream != Some(id) {
                    return Err(conflict(
                        "the staged Stream does not belong to this Message",
                    ));
                }
                ordered.extend_from_slice(&id.to_be_bytes());
                if !retry {
                    let marker = private(parent, id);
                    if batch.read(&self.store, PUBLICATION, &marker)?.is_none() {
                        return Err(conflict("child Stream is not staged under this parent"));
                    }
                    super::staging::release(&self.store, batch, marker)?;
                }
            }
        }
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

// Distinct from single (16 bytes) and batch (17 bytes) decisions.
pub(crate) fn private(parent: XmipMessageId, stream: u128) -> Vec<u8> {
    [parent.value().to_be_bytes(), stream.to_be_bytes()].concat()
}

#[cfg(test)]
mod tests;
