//! The operations numbered from 22 on, written and read as `super`'s `Form`
//! writes and reads the rest: each its number and its fields.

use codec::CodecError;
use codec::cursor::Cursor;
use codec::field;
use codec::form::Form;
use codec::writer::ByteWriter;
use xcore::{AuditId, SecretName, XmipJourneyId, XmipStreamId};

use super::super::act::{ActOutcome, ActRecord};
use super::super::due::DuePart;
use super::super::hand_on::HandOn;
use super::super::instance::Turn;
use super::super::membership::MemberRecord;
use super::super::query::Query;
use super::super::record::{Claim, XmipStreamChunk};
use super::super::secret::SecretRecord;
use super::super::standby::Follow;
use super::super::stream::XmipStreamRecord;
use super::Request;
mod administered;

pub(super) fn publication_header(out: &mut Vec<u8>, parent: xcore::XmipMessageId) {
    out.byte(57);
    out.u128_be(parent.value());
}

pub(super) fn stream_ids(out: &mut Vec<u8>, streams: &[u128]) {
    field::many(out, streams, |out, id| {
        out.u128_be(*id);
    });
}

impl Request {
    /// The operations numbered from 22 on, read as `read` reads the rest.
    pub(super) fn read_late(number: u8, cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(match number {
            22 => Self::Query(Query::read(cursor)?),
            23 => Self::WriteStream(
                XmipStreamChunk::read(cursor)?,
                XmipStreamRecord::read(cursor)?,
            ),
            24 => Self::ReadStream(XmipStreamId::new(cursor.u128_be()?)),
            25 => {
                let id = AuditId::new(cursor.u128_be()?);
                let carried = cursor.byte()? != 0;
                let stream = XmipStreamId::new(cursor.u128_be()?);
                Self::ReadKeptAuditChunk(id, carried.then_some(stream), cursor.u32_be()?)
            }
            26 => {
                let id = AuditId::new(cursor.u128_be()?);
                Self::ReadKeptAuditStream(id, XmipStreamId::new(cursor.u128_be()?))
            }
            93 => Self::HandOnRead(
                HandOn::read(cursor)?,
                field::read_many(cursor, Cursor::u128_be)?,
                cursor.u32_be()?,
            ),
            90 => Self::ArchivedAudit(field::read_text(cursor)?),
            27 => Self::ReadFailed(cursor.u128_be()?, cursor.u64_be()?, cursor.u32_be()?),
            28 => Self::ReadDue(
                cursor.u128_be()?,
                DuePart::read(cursor)?,
                (cursor.u64_be()?, cursor.u64_be()?),
                cursor.u32_be()?,
            ),
            29 => Self::Standing,
            30 | 73 => Self::Follow(Follow::read(cursor)?, number == 73),
            31 => Self::Turn(Box::new(Turn::read_fields(cursor)?)),
            68 => Self::Turn(Box::new(Turn::read(cursor)?)),
            32 => Self::ReadInstance(cursor.u128_be()?),
            33 => Self::ReadInstanceKey(cursor.u128_be()?),
            34 => Self::WriteSecret(Box::new(SecretRecord::read(cursor)?)),
            35 => Self::ReadSecret(
                SecretName::new(field::read_text(cursor)?).map_err(CodecError::new)?,
            ),
            36 => Self::ListSecrets,
            37 => {
                let (token, holder) = (cursor.u128_be()?, field::read_text(cursor)?);
                let (seen, bound) = (Vec::read(cursor)?, cursor.u64_be()?);
                Self::Wait(token, holder, seen, bound, cursor.u32_be()?)
            }
            38 => Self::EndWait(cursor.u128_be()?),
            39 => {
                let (queue, at) = (cursor.u128_be()?, cursor.u64_be()?);
                Self::ReadClaimed(queue, at, XmipJourneyId::new(cursor.u128_be()?))
            }
            40 => Self::ClaimAhead(Claim::read(cursor)?, cursor.u64_be()?),
            41 => Self::AskAct(Box::new(ActRecord::read(cursor)?)),
            42 => Self::DecideAct(
                cursor.u128_be()?,
                ActOutcome::read(cursor)?,
                field::read_text(cursor)?,
            ),
            43 => {
                let (node, after) = (field::read_text(cursor)?, cursor.u64_be()?);
                Self::ReadActs(node, after, cursor.u32_be()?, cursor.byte()? != 0)
            }
            44 => Self::WriteMember(Box::new(MemberRecord::read(cursor)?)),
            45 => Self::ReadMembers,
            46 => Self::ReadHead(cursor.u128_be()?, cursor.u32_be()?),
            47 => Self::Standbys,
            94 => Self::ChangeDebugger(Box::new(debugger::Change::read(cursor)?)),
            95 => Self::ReadDebugger(debugger::Read::read(cursor)?),
            48 => Self::ReadHop(cursor.u128_be()?),
            49 => Self::WriteCrossings(Vec::read(cursor)?),
            50 => Self::ReadCrossings,
            74 => Self::ReadTurn(
                field::read_many(cursor, Cursor::u128_be)?,
                cursor.u128_be()?,
            ),
            51 => {
                let keys = (0..cursor.how_many()?)
                    .map(|_| cursor.u128_be())
                    .collect::<codec::Result<Vec<_>>>()?;
                Self::ReadInstanceFor(keys, cursor.u128_be()?)
            }
            52 => Self::ReadHeads(field::read_many(cursor, Cursor::u128_be)?, cursor.u32_be()?),
            53 => Self::ClaimRead(
                cursor.u128_be()?,
                cursor.u64_be()?,
                Claim::read(cursor)?,
                cursor.u64_be()?,
                field::read_optional(cursor, Cursor::u128_be)?,
            ),
            54 => Self::ReadProcessPopulation(
                cursor.u128_be()?,
                field::read_optional(cursor, Cursor::u64_be)?,
            ),
            55 => Self::IndexProcessLife(
                Vec::read(cursor)?,
                field::read_optional(cursor, Cursor::u128_be)?,
            ),
            56 => Self::PublishBatch(
                xcore::XmipMessageId::new(cursor.u128_be()?),
                Vec::read(cursor)?,
            ),
            57 => Self::PublishRecords(
                xcore::XmipMessageId::new(cursor.u128_be()?),
                Vec::read(cursor)?,
                field::read_many(cursor, Cursor::u128_be)?,
            ),
            58 => Self::StageRecord(
                xcore::XmipMessageId::new(cursor.u128_be()?),
                XmipStreamChunk::read(cursor)?,
            ),
            61 => Self::PublishInline(
                xcore::XmipMessageId::new(cursor.u128_be()?),
                Vec::read(cursor)?,
                Vec::read(cursor)?,
            ),
            62 => Self::TurnInline(Box::new(Turn::read_fields(cursor)?), Vec::read(cursor)?),
            69 => Self::TurnInline(Box::new(Turn::read(cursor)?), Vec::read(cursor)?),
            63 => Self::Prepare(
                xcore::XmipMessageId::new(cursor.u128_be()?),
                cursor.u64_be()?,
                Box::new(super::Publication::read(cursor)?),
                XmipStreamChunk::read(cursor)?,
            ),
            64 => Self::Seal(
                xcore::XmipMessageId::new(cursor.u128_be()?),
                cursor.u64_be()?,
            ),
            65 => Self::ReleasePage,
            67 => Self::PrepareChunk(
                XmipStreamChunk::read(cursor)?,
                field::read_optional(cursor, XmipStreamRecord::read)?,
            ),
            66 => Self::ReleaseThrough(xcore::XmipMessageId::new(cursor.u128_be()?)),
            60 => Self::RenewRecords(xcore::XmipMessageId::new(cursor.u128_be()?)),
            59 => Self::DiscardRecord(
                xcore::XmipMessageId::new(cursor.u128_be()?),
                XmipStreamId::new(cursor.u128_be()?),
            ),
            other => return Err(CodecError::new(format!("no operation is numbered {other}"))),
        })
    }

    /// The operations numbered from 22 on, written as `write` writes the rest.
    pub(super) fn write_late(&self, out: &mut Vec<u8>) {
        match self {
            Self::Query(query) => {
                out.byte(22);
                query.write(out);
            }
            Self::WriteStream(last, stream) => {
                out.byte(23);
                last.write(out);
                stream.write(out);
            }
            Self::ReadStream(id) => {
                out.byte(24);
                out.u128_be(id.value());
            }
            Self::ReadKeptAuditChunk(id, stream, index) => {
                out.byte(25);
                out.u128_be(id.value());
                out.byte(u8::from(stream.is_some()));
                out.u128_be(stream.map_or(0, XmipStreamId::value));
                out.u32_be(*index);
            }
            Self::ReadKeptAuditStream(id, stream) => {
                out.byte(26);
                out.u128_be(id.value());
                out.u128_be(stream.value());
            }
            Self::ArchivedAudit(writer) => {
                out.byte(90);
                field::text(out, writer);
            }
            Self::ReadFailed(queue, from, most) => {
                out.byte(27);
                out.u128_be(*queue);
                out.u64_be(*from);
                out.u32_be(*most);
            }
            Self::ReadDue(queue, part, (due, place), most) => {
                out.byte(28);
                out.u128_be(*queue);
                part.write(out);
                out.u64_be(*due);
                out.u64_be(*place);
                out.u32_be(*most);
            }
            Self::Standing => {
                out.byte(29);
            }
            Self::Follow(follow, incremental) => {
                out.byte(if *incremental { 73 } else { 30 });
                follow.write(out);
            }
            Self::Turn(turn) => turn.write_request(out, 31, 68),
            Self::ReadInstance(id) => {
                out.byte(32);
                out.u128_be(*id);
            }
            Self::ReadInstanceKey(id) => {
                out.byte(33);
                out.u128_be(*id);
            }
            Self::WriteSecret(secret) => {
                out.byte(34);
                secret.write(out);
            }
            Self::ReadSecret(name) => {
                out.byte(35);
                field::text(out, name.as_str());
            }
            Self::ListSecrets => {
                out.byte(36);
            }
            Self::Wait(token, holder, seen, bound, due) => {
                out.byte(37);
                out.u128_be(*token);
                field::text(out, holder);
                seen.write(out);
                out.u64_be(*bound);
                out.u32_be(*due);
            }
            Self::EndWait(token) => {
                out.byte(38);
                out.u128_be(*token);
            }
            Self::ReadClaimed(queue, at, journey) => {
                out.byte(39);
                out.u128_be(*queue);
                out.u64_be(*at);
                out.u128_be(journey.value());
            }
            Self::ClaimAhead(claim, lease) => {
                out.byte(40);
                claim.write(out);
                out.u64_be(*lease);
            }
            // Numbered from 41 on.
            _ => self.write_administered(out),
        }
    }
}
