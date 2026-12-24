//! Check Resume priority and resolve the correlated Instance in one request.
//! Only the keys owned by this Journey travel back with the record.

use codec::cursor::Cursor;
use codec::field;
use codec::form::Form;
use codec::writer::ByteWriter;

use super::{InstanceRecord, XmipStorage};
use crate::PersistError;

/// What a worker needs before it starts a correlated turn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TurnRead {
    /// Instance identifier, checkpoint if present, and keys to release on commit.
    Ready(u128, Option<InstanceRecord>, Vec<u128>),
    /// Another Journey goes first. Watch this queue at the observed position.
    Behind { queue: u128, at: u64 },
}

pub(super) fn resolve<S: XmipStorage + ?Sized>(
    storage: &S,
    keys: &[u128],
    journey: u128,
) -> Result<TurnRead, PersistError> {
    let mut mine = Vec::new();
    for &queue in keys {
        let head = storage.read_head(queue, 1)?;
        if let Some(moving) = head.moving {
            moving.wait()?;
        }
        let page = head.held;
        if page.count == 0 {
            continue;
        }
        if page
            .held
            .first()
            .is_none_or(|first| first.hold.journey.value() != journey)
        {
            return Ok(TurnRead::Behind {
                queue,
                at: page.next.saturating_sub(page.count),
            });
        }
        mine.push(queue);
    }
    let (id, record) = storage.read_instance_for(keys, journey)?;
    Ok(TurnRead::Ready(id, record, mine))
}

impl Form for TurnRead {
    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::Ready(id, record, keys) => {
                out.byte(0);
                out.u128_be(*id);
                field::optional(out, record.as_ref(), |out, record| record.write(out));
                field::many(out, keys, |out, key| {
                    out.u128_be(*key);
                });
            }
            Self::Behind { queue, at } => {
                out.byte(1);
                out.u128_be(*queue);
                out.u64_be(*at);
            }
        }
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        match cursor.byte()? {
            0 => Ok(Self::Ready(
                cursor.u128_be()?,
                field::read_optional(cursor, InstanceRecord::read)?,
                field::read_many(cursor, Cursor::u128_be)?,
            )),
            1 => Ok(Self::Behind {
                queue: cursor.u128_be()?,
                at: cursor.u64_be()?,
            }),
            tag => Err(codec::CodecError::new(format!("unknown turn read {tag}"))),
        }
    }
}
