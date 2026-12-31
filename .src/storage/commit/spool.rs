//! A routed child stays private until a durable parent decision releases
//! the ordered sequence. Each later transaction advances the cursor together
//! with its queue entries, audit and removal of the private row.
use super::{Batch, Done, Op, PUBLICATION, Writer, malformed, private_child, staging};
use crate::storage::{Publication, XmipStreamChunk};
use crate::{Engine, PersistError};
use codec::form::Form;
use xcore::XmipMessageId;

const HEAD: &[u8] = b"out-head";
const TAIL: &[u8] = b"out-tail";

fn key(prefix: &[u8], parent: XmipMessageId) -> Vec<u8> {
    [prefix, &parent.value().to_be_bytes()].concat()
}
fn row(parent: XmipMessageId, index: u64) -> Vec<u8> {
    [key(b"row", parent), index.to_be_bytes().to_vec()].concat()
}
fn queue(index: u64) -> Vec<u8> {
    [b"out".as_slice(), &index.to_be_bytes()].concat()
}
fn number(v: &[u8]) -> Result<u64, PersistError> {
    v.try_into()
        .map(u64::from_be_bytes)
        .map_err(|_size| malformed("bad publication cursor"))
}
pub(super) fn owner(marker: &[u8]) -> Vec<u8> {
    [b"of", marker].concat()
}
fn set(batch: &mut Batch<'_>, at: Vec<u8>, n: u64) {
    batch.put(PUBLICATION, at, Some(n.to_be_bytes().to_vec()));
}

impl<R: Engine> Writer<R> {
    // Order recovery behind earlier writes, including a lost publish reply.
    // Private staging rows alone never authorize removing the input.
    pub(super) fn has_publication(
        &self,
        batch: &Batch<'_>,
        parent: XmipMessageId,
    ) -> Result<Done, PersistError> {
        let exists = |at: &[u8]| batch.inspect(&self.store, PUBLICATION, at, |_| ());
        Ok(Done::Yes(
            exists(&parent.value().to_be_bytes())?.is_some()
                || exists(&super::debatch::batch_key(parent))?.is_some()
                || exists(&crate::storage::source::received_key(parent))?.is_some()
                || self.position_of(batch, &key(b"sealed", parent))? > 0,
        ))
    }

    fn position_of(&self, batch: &Batch<'_>, at: &[u8]) -> Result<u64, PersistError> {
        batch
            .read(&self.store, PUBLICATION, at)?
            .map_or(Ok(0), |v| number(&v))
    }

    pub(super) fn prepare(
        &self,
        batch: &mut Batch<'_>,
        parent: XmipMessageId,
        index: u64,
        child: &Publication,
        chunk: &XmipStreamChunk,
    ) -> Result<Done, PersistError> {
        let id = child.message.message;
        let stream = chunk.stream.value();
        if id == parent || child.message.facts.stream != Some(stream) || !child.claims.is_empty() {
            return Err(malformed("invalid deferred child or early claim"));
        }
        let count = key(b"pending", parent);
        let next = self.position_of(batch, &count)?;
        let slot = row(parent, index);
        let marker = private_child(parent, stream);
        let prepared = child.bytes();
        if index < next
            && batch.read(&self.store, PUBLICATION, &slot)?.as_deref() == Some(prepared.as_slice())
        {
            return self.stage_record(batch, parent, chunk, false);
        }
        let message = id.value().to_be_bytes().to_vec();
        if next != index
            || index >= i64::MAX as u64
            || batch
                .read(&self.store, PUBLICATION, &key(b"sealed", parent))?
                .is_some()
            || batch.read(&self.store, PUBLICATION, &marker)?.is_some()
            || batch.read(&self.store, PUBLICATION, &message)?.is_some()
        {
            return Err(malformed("conflicting private child or position"));
        }
        for journey in &child.journeys {
            let id = journey.journey.value().to_be_bytes();
            let reservation = [b"reserved".as_slice(), &id].concat();
            if batch
                .read(&self.store, PUBLICATION, &reservation)?
                .is_some()
                || batch.read(&self.store, super::JOURNEY, &id)?.is_some()
            {
                return Err(malformed("a Journey identifier was reused"));
            }
            batch.put(PUBLICATION, reservation, Some(Vec::new()));
        }
        self.stage_record(batch, parent, chunk, false)?;
        batch.put(PUBLICATION, message, Some(Vec::new()));
        batch.put(PUBLICATION, slot, Some(prepared));
        set(batch, owner(&marker), index);
        set(batch, count, index + 1);
        Ok(Done::Written)
    }

    pub(super) fn seal(
        &self,
        batch: &mut Batch<'_>,
        parent: XmipMessageId,
        count: u64,
    ) -> Result<Done, PersistError> {
        let sealed = key(b"sealed", parent);
        if count != 0 && self.position_of(batch, &sealed)? == count {
            return Ok(Done::Written);
        }
        let pending = key(b"pending", parent);
        if count == 0
            || count > i64::MAX as u64
            || self.position_of(batch, &pending)? != count
            || batch.read(&self.store, PUBLICATION, &sealed)?.is_some()
        {
            return Err(malformed("incomplete or conflicting parent decision"));
        }
        let tail = self.position_of(batch, TAIL)?;
        set(
            batch,
            TAIL.to_vec(),
            tail.checked_add(1)
                .ok_or_else(|| malformed("publication queue full"))?,
        );
        batch.put(
            PUBLICATION,
            queue(tail),
            Some(parent.value().to_be_bytes().to_vec()),
        );
        batch.put(PUBLICATION, pending, None);
        set(batch, sealed, count);
        set(batch, key(b"released", parent), 0);
        Ok(Done::Written)
    }

    fn remove_plan(
        &self,
        batch: &mut Batch<'_>,
        parent: XmipMessageId,
        index: u64,
    ) -> Result<Publication, PersistError> {
        let slot = row(parent, index);
        let bytes = batch
            .read(&self.store, PUBLICATION, &slot)?
            .ok_or_else(|| malformed("missing prepared child"))?;
        let child = Publication::from_bytes(&bytes)?;
        let stream = child
            .message
            .facts
            .stream
            .ok_or_else(|| malformed("missing child Stream"))?;
        batch.put(PUBLICATION, slot, None);
        batch.put(PUBLICATION, owner(&private_child(parent, stream)), None);
        batch.put(
            PUBLICATION,
            child.message.message.value().to_be_bytes().to_vec(),
            None,
        );
        for journey in &child.journeys {
            batch.put(
                PUBLICATION,
                [
                    b"reserved".as_slice(),
                    &journey.journey.value().to_be_bytes(),
                ]
                .concat(),
                None,
            );
        }
        Ok(child)
    }

    pub(super) fn cancel_prepared(
        &self,
        batch: &mut Batch<'_>,
        parent: XmipMessageId,
        marker: &[u8],
    ) -> Result<bool, PersistError> {
        let Some(id) = batch.read(&self.store, PUBLICATION, &owner(marker))? else {
            return Ok(true);
        };
        if self.position_of(batch, &key(b"sealed", parent))? > 0 {
            return Ok(false);
        }
        self.remove_plan(batch, parent, number(&id)?)?;
        let pending = key(b"pending", parent);
        let abandoned = 1_u64 << 63;
        let n = (self.position_of(batch, &pending)? & !abandoned)
            .checked_sub(1)
            .ok_or_else(|| malformed("invalid abandoned count"))?;
        if n == 0 {
            batch.put(PUBLICATION, pending, None);
        } else {
            set(batch, pending, n | abandoned);
        }
        Ok(true)
    }

    pub(super) fn release_page(
        &mut self,
        batch: &mut Batch<'_>,
        now: i128,
        through: Option<XmipMessageId>,
    ) -> Result<Done, PersistError> {
        if let Some(target) = through
            && batch
                .read(&self.store, PUBLICATION, &key(b"released", target))?
                .is_none()
        {
            return Ok(Done::Yes(false));
        }
        let head = self.position_of(batch, HEAD)?;
        let Some(raw) = batch.read(&self.store, PUBLICATION, &queue(head))? else {
            return Ok(Done::Yes(false));
        };
        let parent = XmipMessageId::new(u128::from_be_bytes(
            raw.try_into()
                .map_err(|_size| malformed("invalid queued parent"))?,
        ));
        let count = self.position_of(batch, &key(b"sealed", parent))?;
        let cursor = key(b"released", parent);
        let mut position = self.position_of(batch, &cursor)?;
        if position >= count {
            return Err(malformed("invalid sealed batch"));
        }
        let mut bytes = 0;
        for _ in 0..64 {
            let child = self.remove_plan(batch, parent, position)?;
            let stream = child
                .message
                .facts
                .stream
                .ok_or_else(|| malformed("missing child Stream"))?;
            staging::release(&self.store, batch, private_child(parent, stream))?;
            bytes += child.message.body.len()
                + child.held.iter().map(|hold| hold.body.len()).sum::<usize>();
            self.decide(Op::Publish(Box::new(child)), now, batch)?;
            position += 1;
            if position == count || bytes >= 1024 * 1024 {
                break;
            }
        }
        if position == count {
            batch.put(PUBLICATION, queue(head), None);
            batch.put(PUBLICATION, cursor, None);
            set(batch, HEAD.to_vec(), head + 1);
        } else {
            set(batch, cursor, position);
        }
        Ok(Done::Yes(through != Some(parent) || position < count))
    }
}

#[cfg(test)]
mod tests;
