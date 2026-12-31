//! A source's receipt and content digest precede the usual publication fields.
use super::{Request, late};
use crate::storage::{BatchInput, Publication, SourceWrite, stream::read_digest};
use crate::storage::{Receipt, ReceiveInput, XmipStreamChunk, XmipStreamRecord};
use codec::{cursor::Cursor, field, form::Form, writer::ByteWriter};
use std::time::Duration;
use xcore::clock::nanos_u64;
use xcore::{XmipMessageId, XmipStreamId};

pub(super) fn write(
    out: &mut Vec<u8>,
    receipt: Option<&Receipt>,
    digest: &[u8; 32],
    input: Option<&crate::storage::XmipReceiveStreams>,
    write: &SourceWrite,
) {
    let positioned = input.is_some_and(|s| s.checkpoint.is_some());
    out.byte(
        if positioned { 10 } else { 0 }
            + match write {
                SourceWrite::One(_) => 75,
                SourceWrite::Inline(..) => 76,
                SourceWrite::Records(..) => 77,
                SourceWrite::Seal(..) => 78,
            },
    );
    field::optional(out, receipt, |out, receipt| {
        out.extend_from_slice(&receipt.source);
        out.u64_be(nanos_u64(receipt.kept));
    });
    out.extend_from_slice(digest);
    field::optional(out, input, |out, streams| {
        if let Some((key, position)) = streams.checkpoint.as_deref() {
            out.extend_from_slice(key);
            field::text(out, position);
        }
        out.u128_be(streams.original.value());
        field::optional(out, streams.converted.as_ref(), |out, (id, hash)| {
            out.u128_be(id.value());
            out.extend_from_slice(hash);
        });
        field::optional(out, streams.received.as_ref(), |out, id| {
            out.u128_be(id.value());
        });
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
    let source = field::read_optional(cursor, |c| {
        Ok(Receipt {
            source: read_digest(c)?,
            kept: Duration::from_nanos(c.u64_be()?),
        })
    })?;
    let digest = read_digest(cursor)?;
    let input = field::read_optional(cursor, |c| {
        Ok(crate::storage::XmipReceiveStreams {
            checkpoint: if tag >= 85 {
                Some(Box::new((read_digest(c)?, field::read_text(c)?)))
            } else {
                None
            },
            original: XmipStreamId::new(c.u128_be()?),
            converted: field::read_optional(c, |c| {
                Ok((XmipStreamId::new(c.u128_be()?), read_digest(c)?))
            })?,
            received: field::read_optional(c, |c| Ok(XmipMessageId::new(c.u128_be()?)))?,
        })
    })?;
    let write = match if tag >= 85 { tag - 10 } else { tag } {
        75 => SourceWrite::from(Publication::read(cursor)?),
        76 => SourceWrite::Inline(
            XmipMessageId::new(cursor.u128_be()?),
            Vec::read(cursor)?,
            Vec::read(cursor)?,
        ),
        77 => SourceWrite::Records(
            XmipMessageId::new(cursor.u128_be()?),
            Vec::read(cursor)?,
            field::read_many(cursor, Cursor::u128_be)?,
        ),
        _ => SourceWrite::Seal(XmipMessageId::new(cursor.u128_be()?), cursor.u64_be()?),
    };
    Ok(Request::PublishSource(
        source,
        digest,
        input,
        Box::new(write),
    ))
}

/// The number of a batch published whole: how many inputs, then each as the
/// decision it would be alone.
pub(super) const BATCH: u8 = 89;

pub(super) fn write_batch(out: &mut Vec<u8>, inputs: &[BatchInput]) {
    out.byte(BATCH);
    out.how_many(inputs.len());
    for one in inputs {
        write(out, None, &one.digest, Some(&one.streams), &one.write);
    }
}

pub(super) fn read_batch(cursor: &mut Cursor<'_>) -> codec::Result<Request> {
    let count = cursor.how_many()?;
    let mut inputs = Vec::new();
    for _ in 0..count {
        let tag = cursor.byte()?;
        match read(tag, cursor)? {
            Request::PublishSource(None, digest, Some(streams), write) => inputs.push(BatchInput {
                digest,
                streams,
                write: *write,
            }),
            _ => {
                return Err(codec::CodecError::new(
                    "an input of a batch says no more than its Streams",
                ));
            }
        }
    }
    Ok(Request::PublishInputs(inputs))
}

pub(super) fn append(out: &mut Vec<u8>, input: &ReceiveInput) {
    match input {
        ReceiveInput::Append(piece, end) => {
            out.byte(79);
            piece.write(out);
            field::optional(out, end.as_ref(), |out, record| record.write(out));
        }
        ReceiveInput::Renew(original, converted) => {
            out.byte(83);
            out.u128_be(original.value());
            field::optional(out, converted.as_ref(), |out, id| {
                out.u128_be(id.value());
            });
        }
        ReceiveInput::Retain(stream, hash) => {
            out.byte(82);
            out.u128_be(stream.value());
            out.extend_from_slice(hash);
        }
        ReceiveInput::Reindex(parent, stream) => {
            out.byte(81);
            out.u128_be(parent.value());
            out.u128_be(stream.value());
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
            XmipStreamChunk::read(cursor)?,
            field::read_optional(cursor, XmipStreamRecord::read)?,
        )
    } else if tag == 83 {
        ReceiveInput::Renew(
            XmipStreamId::new(cursor.u128_be()?),
            field::read_optional(cursor, |c| c.u128_be().map(XmipStreamId::new))?,
        )
    } else if tag == 82 {
        ReceiveInput::Retain(XmipStreamId::new(cursor.u128_be()?), read_digest(cursor)?)
    } else if tag == 81 {
        ReceiveInput::Reindex(
            XmipMessageId::new(cursor.u128_be()?),
            XmipStreamId::new(cursor.u128_be()?),
        )
    } else {
        ReceiveInput::Discard(XmipStreamId::new(cursor.u128_be()?))
    }))
}
