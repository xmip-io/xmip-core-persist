//! A broker record and its first Publication share one atomic Ledger decision.
use super::retention::receipt_key;
use super::{Batch, Done, Op, PUBLICATION, Writer};
use crate::storage::{BatchInput, SourceWrite};
use crate::{Engine, PersistError};

impl<R: Engine> Writer<R> {
    /// Every one of `inputs` decided in the one operation, whose stage is
    /// dropped whole where any is refused (`super::batch`).
    pub(super) fn receive_batch(
        &mut self,
        batch: &mut Batch<'_>,
        now: i128,
        inputs: Vec<BatchInput>,
    ) -> Result<Done, PersistError> {
        if inputs.is_empty() {
            return Err(super::malformed("a batch holds no input to publish"));
        }
        let mut claims = Vec::new();
        for one in inputs {
            let streams = Some(one.streams);
            match self.receive_once(batch, now, None, one.digest, streams, one.write)? {
                Done::Claims(held) => claims.extend(held),
                _ => return Err(super::malformed("an input of a batch was received before")),
            }
        }
        Ok(Done::Claims(claims))
    }

    pub(super) fn receive_once(
        &mut self,
        batch: &mut Batch<'_>,
        now: i128,
        receipt: Option<crate::storage::Receipt>,
        digest: [u8; 32],
        input: Option<crate::storage::XmipReceiveStreams>,
        asked: SourceWrite,
    ) -> Result<Done, PersistError> {
        let parent = asked.message();
        let id = parent.value().to_be_bytes();
        // A receive step publishes the claimed Message under an ID of its own.
        // The claimed one is decided once, as a source record is.
        let received = (input.as_ref())
            .and_then(|streams| streams.received)
            .filter(|received| *received != parent)
            .map(crate::storage::source::received_key);
        if let Some(key) = &received
            && let Some(published) = batch.read(&self.store, PUBLICATION, key)?
            && published != id
        {
            batch.put(PUBLICATION, key.clone(), Some(published));
            return Ok(Done::Written);
        }
        let mut known = None;
        let fresh = if let Some(receipt) = receipt {
            let key = receipt_key(&receipt.source);
            if let Some(original) = batch.read(&self.store, PUBLICATION, &key)? {
                if original.len() != 48 || original[..32] != digest {
                    return Err(PersistError::Failed {
                        reason: "Receive source content changed or receipt invalid".into(),
                    });
                }
                // Reach the same durability boundary on reconnect. Only a
                // wire retry of the original request gets outstanding claims.
                if original[32..] != id {
                    batch.put(PUBLICATION, key, Some(original));
                    return Ok(Done::Written);
                }
                known = Some((key, original));
                false
            } else {
                self.keep_receipt(batch, &receipt)?;
                known = Some((key, [digest.as_slice(), &id].concat()));
                true
            }
        } else {
            if input.is_none() {
                return Err(super::malformed("missing Receive payload"));
            }
            match &asked {
                SourceWrite::One(_) => batch.read(&self.store, PUBLICATION, &id)?.is_none(),
                _ => matches!(self.has_publication(batch, parent)?, Done::Yes(false)),
            }
        };
        if fresh && let Some(streams) = input {
            if let Some((key, position)) = streams.checkpoint.as_deref() {
                let key = crate::storage::source::checkpoint_key(key);
                if known.is_none() || position.is_empty() || position.len() > 129 {
                    return Err(super::malformed("invalid ordered source position"));
                }
                let previous = batch.read(&self.store, PUBLICATION, &key)?;
                let next = ordinal(position.as_bytes())?;
                if let Some(previous) = previous
                    && ordinal(&previous)? >= next
                {
                    return Err(super::malformed("stale ordered source position"));
                }
                batch.put(PUBLICATION, key, Some(position.as_bytes().to_vec()));
            }
            let payload = streams
                .converted
                .map_or(streams.original, |(stream, _)| stream);
            if let SourceWrite::One(one) = &asked {
                if one.message.facts.stream != Some(payload.value()) {
                    return Err(super::malformed(
                        "private Stream does not belong to this Message",
                    ));
                }
            } else if streams.converted.is_some() {
                return Err(super::malformed("Debatch retains only the original"));
            }
            self.commit_input(batch, streams.original, digest)?;
            if let Some((stream, hash)) = streams.converted {
                self.commit_input(batch, stream, hash)?;
            }
            if streams.converted.is_some() || !matches!(asked, SourceWrite::One(_)) {
                let key = [b"receive/original/".as_slice(), &id].concat();
                batch.put(
                    PUBLICATION,
                    key,
                    Some(streams.original.value().to_be_bytes().to_vec()),
                );
            }
        }
        let op = match asked {
            SourceWrite::One(one) => Op::Publish(one),
            SourceWrite::Inline(parent, children, chunks) => {
                Op::PublishInline(parent, children, chunks)
            }
            SourceWrite::Records(parent, children, ids) => {
                Op::PublishRecords(parent, children, ids)
            }
            SourceWrite::Seal(parent, count) => Op::Seal(parent, count),
        };
        let done = match self.decide(op, now, batch)? {
            Done::Written => Done::Claims(Vec::new()),
            other => other,
        };
        if let Some((key, value)) = known {
            batch.put(PUBLICATION, key, Some(value));
        }
        if let Some(key) = received {
            batch.put(PUBLICATION, key, Some(id.to_vec()));
        }
        Ok(done)
    }
}

// Kafka offsets and Kinesis sequence numbers are decimal. Redis appends a
// second decimal component. Compare digits without narrowing large numbers.
type Ordinal<'a> = (usize, &'a [u8], usize, &'a [u8]);
fn ordinal(bytes: &[u8]) -> Result<Ordinal<'_>, PersistError> {
    let mut parts = bytes.split(|b| *b == b'-');
    let first = parts.next().unwrap_or_default();
    let second = parts.next().unwrap_or(b"0");
    if parts.next().is_some()
        || [first, second].iter().any(|part| {
            part.is_empty()
                || !part.iter().all(u8::is_ascii_digit)
                || (part.len() > 1 && part[0] == b'0')
        })
    {
        return Err(super::malformed("invalid source position"));
    }
    Ok((first.len(), first, second.len(), second))
}

#[cfg(test)]
mod tests;
