//! A witness grant outlives the clock that issued it. Keep the full
//! remaining term in the same encrypted record as the token and fence.
//! Each reopen starts a new elapsed-time interval, even after another crash.
use super::{Batch, Claim, Stored, kept, malformed, stored};
use crate::{EncryptedStore, Engine, PersistError};
use codec::cursor::Cursor;
use codec::writer::ByteWriter;

pub(crate) struct Opening {
    id: u128,
    // Both this and the writer's now come from the same MonotonicClock.
    started: i128,
}

#[derive(Clone, Copy)]
pub(crate) struct Term {
    opening: u128,
    nanos: i128,
}

impl Term {
    pub(super) fn read(cursor: &mut Cursor<'_>) -> Result<Option<Self>, PersistError> {
        if cursor.is_empty() {
            return Ok(None);
        }
        let opening = cursor.u128_be()?;
        let nanos = cursor.i128_be()?;
        if nanos < 0 || !cursor.is_empty() {
            return Err(malformed("invalid witness duration"));
        }
        Ok(Some(Self { opening, nanos }))
    }

    pub(super) fn write(self, out: &mut Vec<u8>) {
        out.u128_be(self.opening).i128_be(self.nanos);
    }
}

impl Stored {
    // A grant from an earlier opening blocks competitors, but is never
    // returned as a fresh grant, even to a replay of the same request.
    pub(super) fn deadline(&self, opening: Option<&Opening>) -> Result<(i128, bool), PersistError> {
        let Some(term) = self.term else {
            if self
                .claim
                .holder
                .strip_prefix("storage/")
                .is_some_and(|id| id.parse::<u128>().is_ok())
            {
                return Err(malformed(
                    "legacy witness grant lacks a safe restart duration",
                ));
            }
            return Ok((self.claim.until_unix_nanos, true));
        };
        let session = opening.ok_or_else(|| malformed("reserved witness key"))?;
        if term.opening == session.id {
            Ok((self.claim.until_unix_nanos, true))
        } else {
            Ok((session.started.saturating_add(term.nanos), false))
        }
    }
}

impl Opening {
    pub(crate) fn new(started: i128) -> Self {
        Self {
            id: u128::from_be_bytes(codec::random::array()),
            started,
        }
    }

    pub(super) fn term(&self, now: i128, until: i128) -> Term {
        Term {
            opening: self.id,
            nanos: until.saturating_sub(now),
        }
    }

    pub(crate) fn renew<R: Engine>(
        &self,
        store: &EncryptedStore<R>,
        batch: &mut Batch<'_>,
        claims: Vec<Claim>,
        now: i128,
        lease: i128,
    ) -> Result<Vec<Claim>, PersistError> {
        let mut held = Vec::with_capacity(claims.len());
        for claim in claims {
            if let Some(previous) = stored(store, batch, &claim)?
                && previous.held_by(&claim)
            {
                let (deadline, current) = previous.deadline(Some(self))?;
                if !current {
                    continue;
                }
                // A shorter renewal must preserve any longer outstanding grant.
                let until = now.saturating_add(lease).max(deadline);
                let term = previous.term.map(|_| self.term(now, until));
                held.push(kept(batch, previous.claim, until, term));
            }
        }
        Ok(held)
    }
}
