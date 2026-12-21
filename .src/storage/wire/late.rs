//! The operations numbered from 22 on, written and read as `super`'s `Form`
//! writes and reads the rest: each its number and its fields.

use codec::CodecError;
use codec::cursor::Cursor;
use codec::field;
use codec::form::Form;
use codec::writer::ByteWriter;
use xcore::{AuditId, JourneyId, SecretName, StreamId};

use super::super::act::{ActOutcome, ActRecord};
use super::super::due::DuePart;
use super::super::instance::Turn;
use super::super::membership::MemberRecord;
use super::super::query::Query;
use super::super::record::{Claim, StreamChunk};
use super::super::secret::SecretRecord;
use super::super::standby::Follow;
use super::super::stream::StreamRecord;
use super::Request;

pub(super) fn publication_header(out: &mut Vec<u8>, parent: xcore::MessageId) {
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
            23 => Self::WriteStream(StreamChunk::read(cursor)?, StreamRecord::read(cursor)?),
            24 => Self::ReadStream(StreamId::new(cursor.u128_be()?)),
            25 => {
                let id = AuditId::new(cursor.u128_be()?);
                let carried = cursor.byte()? != 0;
                let stream = StreamId::new(cursor.u128_be()?);
                Self::ReadKeptAuditChunk(id, carried.then_some(stream), cursor.u32_be()?)
            }
            26 => {
                let id = AuditId::new(cursor.u128_be()?);
                Self::ReadKeptAuditStream(id, StreamId::new(cursor.u128_be()?))
            }
            27 => Self::ReadFailed(cursor.u128_be()?, cursor.u64_be()?, cursor.u32_be()?),
            28 => Self::ReadDue(
                cursor.u128_be()?,
                DuePart::read(cursor)?,
                (cursor.u64_be()?, cursor.u64_be()?),
                cursor.u32_be()?,
            ),
            29 => Self::Standing,
            30 => Self::Follow(Follow::read(cursor)?),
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
                Self::ReadClaimed(queue, at, JourneyId::new(cursor.u128_be()?))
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
            48 => Self::ReadHop(cursor.u128_be()?),
            49 => Self::WriteCrossings(Vec::read(cursor)?),
            50 => Self::ReadCrossings,
            51 => {
                let keys = (0..cursor.u32_be()?)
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
            56 => Self::PublishBatch(xcore::MessageId::new(cursor.u128_be()?), Vec::read(cursor)?),
            57 => Self::PublishRecords(
                xcore::MessageId::new(cursor.u128_be()?),
                Vec::read(cursor)?,
                field::read_many(cursor, Cursor::u128_be)?,
            ),
            58 => Self::StageRecord(
                xcore::MessageId::new(cursor.u128_be()?),
                StreamChunk::read(cursor)?,
            ),
            61 => Self::PublishInline(
                xcore::MessageId::new(cursor.u128_be()?),
                Vec::read(cursor)?,
                Vec::read(cursor)?,
            ),
            62 => Self::TurnInline(Box::new(Turn::read_fields(cursor)?), Vec::read(cursor)?),
            69 => Self::TurnInline(Box::new(Turn::read(cursor)?), Vec::read(cursor)?),
            63 => Self::Prepare(
                xcore::MessageId::new(cursor.u128_be()?),
                cursor.u64_be()?,
                Box::new(super::Publication::read(cursor)?),
                StreamChunk::read(cursor)?,
            ),
            64 => Self::Seal(xcore::MessageId::new(cursor.u128_be()?), cursor.u64_be()?),
            65 => Self::ReleasePage,
            67 => Self::PrepareChunk(
                StreamChunk::read(cursor)?,
                field::read_optional(cursor, StreamRecord::read)?,
            ),
            66 => Self::ReleaseThrough(xcore::MessageId::new(cursor.u128_be()?)),
            60 => Self::RenewRecords(xcore::MessageId::new(cursor.u128_be()?)),
            59 => Self::DiscardRecord(
                xcore::MessageId::new(cursor.u128_be()?),
                StreamId::new(cursor.u128_be()?),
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
                out.u128_be(stream.map_or(0, StreamId::value));
                out.u32_be(*index);
            }
            Self::ReadKeptAuditStream(id, stream) => {
                out.byte(26);
                out.u128_be(id.value());
                out.u128_be(stream.value());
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
            Self::Follow(follow) => {
                out.byte(30);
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

    /// The operations numbered from 41 on — the administration database's
    /// operator acts and membership, then a sequence's head read, who
    /// follows a primary, and what nodes counted across the firewall written
    /// and read — written as `write_late` writes the rest.
    fn write_administered(&self, out: &mut Vec<u8>) {
        match self {
            Self::AskAct(act) => {
                out.byte(41);
                act.write(out);
            }
            Self::DecideAct(act, outcome, said) => {
                out.byte(42);
                out.u128_be(*act);
                outcome.write(out);
                field::text(out, said);
            }
            Self::ReadActs(node, after, most, open) => {
                out.byte(43);
                field::text(out, node);
                out.u64_be(*after);
                out.u32_be(*most);
                out.byte(u8::from(*open));
            }
            Self::WriteMember(member) => {
                out.byte(44);
                member.write(out);
            }
            Self::ReadMembers => {
                out.byte(45);
            }
            Self::ReadHead(queue, most) => {
                out.byte(46);
                out.u128_be(*queue);
                out.u32_be(*most);
            }
            Self::Standbys => {
                out.byte(47);
            }
            Self::ReadHop(id) => {
                out.byte(48);
                out.u128_be(*id);
            }
            Self::WriteCrossings(crossings) => {
                out.byte(49);
                crossings.write(out);
            }
            Self::ReadCrossings => {
                out.byte(50);
            }
            Self::ReadInstanceFor(keys, fallback) => {
                out.byte(51);
                out.u32_be(u32::try_from(keys.len()).unwrap_or(u32::MAX));
                for key in keys {
                    out.u128_be(*key);
                }
                out.u128_be(*fallback);
            }
            Self::ReadHeads(queues, most) => {
                out.byte(52);
                field::many(out, queues, |out, queue| {
                    out.u128_be(*queue);
                });
                out.u32_be(*most);
            }
            Self::ClaimRead(queue, at, claim, lease, instance) => {
                out.byte(53);
                out.u128_be(*queue);
                out.u64_be(*at);
                claim.write(out);
                out.u64_be(*lease);
                field::optional(out, instance.as_ref(), |out, id| {
                    out.u128_be(*id);
                });
            }
            Self::ReadProcessPopulation(definition, day) => {
                out.byte(54);
                out.u128_be(*definition);
                field::optional(out, day.as_ref(), |out, day| {
                    out.u64_be(*day);
                });
            }
            Self::IndexProcessLife(records, finish) => {
                out.byte(55);
                records.write(out);
                field::optional(out, finish.as_ref(), |out, id| {
                    out.u128_be(*id);
                });
            }
            Self::PublishRecords(parent, children, streams) => {
                publication_header(out, *parent);
                children.write(out);
                stream_ids(out, streams);
            }
            Self::StageRecord(parent, chunk) => {
                out.byte(58);
                out.u128_be(parent.value());
                chunk.write(out);
            }
            Self::PublishInline(parent, children, records) => {
                out.byte(61);
                out.u128_be(parent.value());
                children.write(out);
                records.write(out);
            }
            Self::TurnInline(turn, records) => {
                turn.write_request(out, 62, 69);
                records.write(out);
            }
            Self::Prepare(parent, index, child, chunk) => {
                out.byte(63);
                out.u128_be(parent.value());
                out.u64_be(*index);
                child.write(out);
                chunk.write(out);
            }
            Self::Seal(parent, count) => {
                out.byte(64);
                out.u128_be(parent.value());
                out.u64_be(*count);
            }
            Self::PrepareChunk(piece, end) => {
                out.byte(67);
                piece.write(out);
                field::optional(out, end.as_ref(), |out, record| record.write(out));
            }
            Self::ReleaseThrough(parent) => {
                out.byte(66);
                out.u128_be(parent.value());
            }
            Self::ReleasePage => {
                out.byte(65);
            }
            Self::RenewRecords(parent) => {
                out.byte(60);
                out.u128_be(parent.value());
            }
            Self::DiscardRecord(parent, stream) => {
                out.byte(59);
                out.u128_be(parent.value());
                out.u128_be(stream.value());
            }
            Self::PublishBatch(parent, children) => {
                out.byte(56);
                out.u128_be(parent.value());
                children.write(out);
            }
            _ => {}
        }
    }
}
