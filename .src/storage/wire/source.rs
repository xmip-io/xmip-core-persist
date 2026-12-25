//! A source key and content digest precede the usual publication fields.
use super::{Request, late};
use crate::storage::{Publication, SourceWrite, stream::read_digest};
use crate::storage::{ReceiveInput, StreamChunk, StreamRecord};
use codec::{cursor::Cursor, field, form::Form, writer::ByteWriter};
use xcore::{MessageId, StreamId};

pub(super) fn write(
    out: &mut Vec<u8>,
    key: &[u8; 32],
    digest: &[u8; 32],
    input: Option<StreamId>,
    write: &SourceWrite,
) {
    out.byte(match write {
        SourceWrite::One(_) => 75,
        SourceWrite::Inline(..) => 76,
        SourceWrite::Records(..) => 77,
        SourceWrite::Seal(..) => 78,
    });
    out.extend_from_slice(key);
    out.extend_from_slice(digest);
    field::optional(out, input.as_ref(), |out, id| {
        out.u128_be(id.value());
    });
    match write {
        SourceWrite::One(one) => one.write(out),
        SourceWrite::Inline(parent, children, records) => {
            out.u128_be(parent.value());
            children.write(out);
            records.write(out);
        }
        SourceWrite::Records(parent, children, ids) => {
            out.u128_be(parent.value());
            children.write(out);
            late::stream_ids(out, ids);
        }
        SourceWrite::Seal(parent, count) => {
            out.u128_be(parent.value());
            out.u64_be(*count);
        }
    }
}

pub(super) fn read(tag: u8, cursor: &mut Cursor<'_>) -> codec::Result<Request> {
    let source = read_digest(cursor)?;
    let digest = read_digest(cursor)?;
    let input = field::read_optional(cursor, |c| c.u128_be().map(StreamId::new))?;
    let write = match tag {
        75 => SourceWrite::from(Publication::read(cursor)?),
        76 => SourceWrite::Inline(
            MessageId::new(cursor.u128_be()?),
            Vec::read(cursor)?,
            Vec::read(cursor)?,
        ),
        77 => SourceWrite::Records(
            MessageId::new(cursor.u128_be()?),
            Vec::read(cursor)?,
            field::read_many(cursor, Cursor::u128_be)?,
        ),
        _ => SourceWrite::Seal(MessageId::new(cursor.u128_be()?), cursor.u64_be()?),
    };
    Ok(Request::PublishSource(
        source,
        digest,
        input,
        Box::new(write),
    ))
}

pub(super) fn append(out: &mut Vec<u8>, input: &ReceiveInput) {
    match input {
        ReceiveInput::Append(piece, end, key) => {
            out.byte(79);
            piece.write(out);
            field::optional(out, end.as_ref(), |out, record| record.write(out));
            field::optional(out, key.as_ref(), |out, key| out.extend_from_slice(key));
        }
        ReceiveInput::Discard(id) => {
            out.byte(80);
            out.u128_be(id.value());
        }
    }
}

pub(super) fn input(tag: u8, cursor: &mut Cursor<'_>) -> codec::Result<Request> {
    Ok(Request::ReceiveInput(if tag == 79 {
        ReceiveInput::Append(
            StreamChunk::read(cursor)?,
            field::read_optional(cursor, StreamRecord::read)?,
            field::read_optional(cursor, read_digest)?,
        )
    } else {
        ReceiveInput::Discard(StreamId::new(cursor.u128_be()?))
    }))
}
