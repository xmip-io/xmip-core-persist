//! Encode the later Storage requests with their established wire tags.
use super::{Request, publication_header, stream_ids};
use codec::field;
use codec::form::Form;
use codec::writer::ByteWriter;

impl Request {
    /// The operations numbered from 41 on — the administration database's
    /// operator acts and membership, then a sequence's head read, who
    /// follows a primary, and what nodes counted across the firewall written
    /// and read — written as `write_late` writes the rest.
    pub(super) fn write_administered(&self, out: &mut Vec<u8>) {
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
            Self::ChangeDebugger(change) => {
                out.byte(94);
                change.write(out);
            }
            Self::ReadDebugger(read) => {
                out.byte(95);
                read.write(out);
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
            Self::ReadTurn(keys, journey) => {
                out.byte(74);
                field::many(out, keys, |out, key| {
                    out.u128_be(*key);
                });
                out.u128_be(*journey);
            }
            Self::ReadInstanceFor(keys, fallback) => {
                out.byte(51);
                out.how_many(keys.len());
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
            Self::HandOnRead(hand_on, queues, most) => {
                out.byte(93);
                hand_on.write(out);
                stream_ids(out, queues);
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
