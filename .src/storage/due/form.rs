//! What a read of what is due is, as it crosses to a Storage node and is kept.

use super::{DuePart, DuePlaces, DueQueue};
use codec::CodecError;
use codec::cursor::Cursor;
use codec::form::Form;
use codec::writer::ByteWriter;

impl Form for DuePlaces {
    fn write(&self, out: &mut Vec<u8>) {
        out.u64_be(self.fresh);
        out.u64_be(self.retry.0);
        out.u64_be(self.retry.1);
        out.u64_be(self.retrying);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            fresh: cursor.u64_be()?,
            retry: (cursor.u64_be()?, cursor.u64_be()?),
            retrying: cursor.u64_be()?,
        })
    }
}

impl Form for DuePart {
    fn write(&self, out: &mut Vec<u8>) {
        out.byte(match self {
            Self::Due => 0,
            Self::Waiting => 1,
            Self::Failed => 2,
        });
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        match cursor.byte()? {
            0 => Ok(Self::Due),
            1 => Ok(Self::Waiting),
            2 => Ok(Self::Failed),
            other => Err(CodecError::new(format!(
                "no part of a queue is numbered {other}"
            ))),
        }
    }
}

impl Form for DueQueue {
    fn write(&self, out: &mut Vec<u8>) {
        self.held.write(out);
        out.u64_be(self.retrying);
        out.byte(u8::from(self.next_due_unix_nanos.is_some()));
        out.i128_be(self.next_due_unix_nanos.unwrap_or_default());
        out.i128_be(self.read_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            held: Vec::read(cursor)?,
            retrying: cursor.u64_be()?,
            next_due_unix_nanos: {
                let waits = cursor.byte()? != 0;
                let due = cursor.i128_be()?;
                waits.then_some(due)
            },
            read_unix_nanos: cursor.i128_be()?,
        })
    }
}
