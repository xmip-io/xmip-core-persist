//! What a Storage node says of itself to another.

use super::super::bootstrap::Bootstrap;
use super::super::copies::DATABASES;
use super::total;
use codec::cursor::Cursor;
use codec::form::Form;
use codec::writer::ByteWriter;

/// What a Storage node is now, as it answers a node or another Storage
/// node asking (`Request::Standing`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Standing {
    /// This Storage node's process, new each time it starts: how a Storage
    /// node finds itself among those its configuration lists.
    pub process: u128,
    /// Whether it is the primary, serving every operation; else a standby,
    /// or one still finding its primary.
    pub primary: bool,
    /// Whether it is a primary stopping in order that has not said yet who
    /// succeeds it: none is promoted meanwhile but the one it names, which
    /// alone is handed its last writes (`super::succession`).
    pub stopping: bool,
    /// The epoch it is in: raised by each promotion, so a primary of an
    /// earlier epoch is known for one (ADR-0056, amendment 2026-10-22).
    pub epoch: u64,
    /// The history its writes are numbered in.
    pub history: u128,
    /// The number of the next write each database takes.
    pub next: [u64; DATABASES],
    /// How far its bootstrap by a whole copy is: it is not promoted until
    /// ready (ADR-0056, amendment 2026-11-12).
    pub bootstrap: Bootstrap,
}

impl Standing {
    /// How many writes it holds of its history, all databases together:
    /// of two standbys of one history, the one holding more is promoted.
    #[must_use]
    pub fn held(&self) -> u64 {
        total(self.next)
    }
}

impl Form for Standing {
    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.process);
        out.byte(u8::from(self.primary));
        out.byte(u8::from(self.stopping));
        out.u64_be(self.epoch);
        out.u128_be(self.history);
        for next in self.next {
            out.u64_be(next);
        }
        self.bootstrap.write(out);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            process: cursor.u128_be()?,
            primary: cursor.byte()? != 0,
            stopping: cursor.byte()? != 0,
            epoch: cursor.u64_be()?,
            history: cursor.u128_be()?,
            next: [cursor.u64_be()?, cursor.u64_be()?, cursor.u64_be()?],
            bootstrap: Bootstrap::read(cursor)?,
        })
    }
}
