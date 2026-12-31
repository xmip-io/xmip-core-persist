//! A claim and dependent reads in one packet. The operations remain separate:
//! a failed read returns the claim to its caller, never conceals its ownership.

use super::claimed::{read_optional, write_optional};
use super::{Claim, Claimed, InstanceRecord, XmipStorage};
use crate::PersistError;
use codec::{cursor::Cursor, field, form::Form, writer::ByteWriter};
use std::time::Duration;

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadWorkError {
    Unanswered(String),
    Panicked(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadWork {
    pub claimed: Claimed,
    /// Requested fallback Instance, absent where none exists or none was requested.
    pub instance: Option<InstanceRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Taken {
    pub claim: Claim,
    /// A read failure leaves the successful claim visible to its caller.
    pub work: Result<ReadWork, ReadWorkError>,
}

pub(super) fn take<S: XmipStorage + ?Sized>(
    storage: &S,
    queue: u128,
    at: u64,
    requested: (xcore::XmipJourneyId, &str, u128),
    lease: Duration,
    instance: Option<u128>,
) -> Result<Option<Box<Taken>>, PersistError> {
    let Some(claim) = storage.claim(requested.0, requested.1, requested.2, lease)? else {
        return Ok(None);
    };
    let read = || -> Result<ReadWork, PersistError> {
        let claimed = storage.read_claimed(queue, at, claim.journey)?;
        let instance = instance
            .map(|id| storage.read_instance_for(&[], id).map(|(_, record)| record))
            .transpose()?
            .flatten();
        Ok(ReadWork { claimed, instance })
    };
    let work = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(read)) {
        Ok(read) => read.map_err(|why| ReadWorkError::Unanswered(why.to_string())),
        Err(thrown) => Err(ReadWorkError::Panicked(xcore::told::said(thrown.as_ref()))),
    };
    Ok(Some(Box::new(Taken { claim, work })))
}

impl Form for Taken {
    fn write(&self, out: &mut Vec<u8>) {
        self.claim.write(out);
        match &self.work {
            Ok(work) => {
                out.byte(1);
                work.claimed.write(out);
                write_optional(out, work.instance.as_ref());
            }
            Err(ReadWorkError::Unanswered(why)) => {
                out.byte(0);
                field::text(out, why);
            }
            Err(ReadWorkError::Panicked(why)) => {
                out.byte(2);
                field::text(out, why);
            }
        }
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        let claim = Claim::read(cursor)?;
        let work = match cursor.byte()? {
            1 => Ok(ReadWork {
                claimed: Claimed::read(cursor)?,
                instance: read_optional(cursor)?,
            }),
            0 => Err(ReadWorkError::Unanswered(field::read_text(cursor)?)),
            2 => Err(ReadWorkError::Panicked(field::read_text(cursor)?)),
            _ => return Err(codec::CodecError::new("no such claimed-read result")),
        };
        Ok(Self { claim, work })
    }
}
