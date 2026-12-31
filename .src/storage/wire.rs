//! Xmip Storage on the wire: one request, one answer, over a mutual TLS
//! connection between a node and a Storage node (ADR-0063, amendment
//! 2026-10-01: *Xmip encrypts to Xmip Node with Role/Type Storage*).
//!
//! A frame is its length, four bytes big-endian, and that many bytes. Large
//! records use ordered pages on one connection (see `pages`). A
//! request is an operation's number and its fields, an answer a verdict and
//! what the operation returned or why it failed. Each record is written in
//! its one binary form ([`Form`]), the form either database seals it in. A
//! connection carries one request at a time and answers it before the next,
//! synchronously, with no async runtime — a claim asked ahead of its sync
//! with two frames, the claim and then when it is durable, and nothing else
//! is asked on its connection before the second is read (ADR-0018,
//! amendment 2026-11-12); a node keeps a connection per
//! Storage node per caller in flight, so many requests are in flight at
//! once and the Storage node's writer shares their sync.

use std::io::{self, Read, Write};

use codec::cursor::Cursor;
use codec::form::Form;
use codec::writer::ByteWriter;
use xcore::{AuditId, SecretName, XmipJourneyId, XmipMessageId, XmipStreamId};

use super::act::{ActOutcome, ActRecord};
use super::audit_entry::AuditEntry;
use super::dead::Replay;
use super::due::DuePart;
use super::hand_on::HandOn;
use super::instance::Turn;
use super::membership::MemberRecord;
use super::operator_state::{ScopePauseRecord, SubscriptionStateRecord};
use super::publication::Publication;
use super::query::Query;
use super::record::{Claim, XmipJourneyRecord, XmipMessageRecord, XmipStreamChunk};
use super::secret::SecretRecord;
use super::standby::Follow;
use super::stream::XmipStreamRecord;
use super::watch::Position;

mod answer;
mod asked;
mod late;
mod operation;
mod pages;
mod source;
pub(super) use pages::{Pages, WINDOW, ask, request, send_parts};

pub(crate) use answer::Answer;

/// One operation asked of Xmip Storage, with its fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Request {
    WriteChunk(XmipStreamChunk),
    PrepareChunk(XmipStreamChunk, Option<XmipStreamRecord>),
    ReadChunk(XmipStreamId, u32),
    WriteMessage(XmipMessageRecord),
    HasPublication(XmipMessageId),
    ReadMessage(XmipMessageId),
    WriteJourney(XmipJourneyRecord),
    ReadJourney(XmipJourneyId),
    Claim(Claim, u64),
    Reserve(Claim, u64),
    ClaimRead(u128, u64, Claim, u64, Option<u128>),
    Renew(Vec<Claim>, u64),
    Release(Claim),
    HandOn(HandOn),
    /// A hand-on, and the heads it leaves, up to so many places of each.
    HandOnRead(HandOn, Vec<u128>, u32),
    WriteAudit(AuditEntry),
    KeepAudit(u32, u64),
    ReadKeptAudit(AuditId),
    WriteScopePause(ScopePauseRecord),
    /// The scopes paused on a node (`super::operator_state`).
    ReadScopePauses(String),
    RemoveScopePause(u128),
    WriteSubscriptionState(SubscriptionStateRecord),
    ReadSubscriptionState(u128),
    Publish(Box<Publication>),
    ReceiveInput(crate::storage::ReceiveInput),
    PublishSource(
        Option<crate::storage::Receipt>,
        [u8; 32],
        Option<crate::storage::XmipReceiveStreams>,
        Box<crate::storage::SourceWrite>,
    ),
    PublishInputs(Vec<crate::storage::BatchInput>),
    PublishBatch(XmipMessageId, Vec<Publication>),
    PublishRecords(XmipMessageId, Vec<Publication>, Vec<u128>),
    StageRecord(XmipMessageId, XmipStreamChunk),
    PublishInline(XmipMessageId, Vec<Publication>, Vec<XmipStreamChunk>),
    TurnInline(Box<Turn>, Vec<XmipStreamChunk>),
    Prepare(XmipMessageId, u64, Box<Publication>, XmipStreamChunk),
    Seal(XmipMessageId, u64),
    ReleasePage,
    ReleaseThrough(XmipMessageId),
    RenewRecords(XmipMessageId),
    DiscardRecord(XmipMessageId, XmipStreamId),
    ReadHeld(u128, u64, u32),
    ReadHeads(Vec<u128>, u32),
    ReadDead(u128, u64, u32),
    ReadDeadMessage(u128, XmipMessageId),
    Replay(Box<Replay>),
    Query(Query),
    WriteStream(XmipStreamChunk, XmipStreamRecord),
    ReadStream(XmipStreamId),
    ReadKeptAuditChunk(AuditId, Option<XmipStreamId>, u32),
    ReadKeptAuditStream(AuditId, XmipStreamId),
    ArchivedAudit(String),
    ReadFailed(u128, u64, u32),
    ReadDue(u128, DuePart, (u64, u64), u32),
    /// What the Storage node is now: primary or standby, in which epoch
    /// (`super::standby`).
    Standing,
    /// A standby asking to be handed the primary's writes from where it is;
    /// the connection carries them from then on, frame after frame.
    Follow(Follow, bool),
    /// A Work Process's turn handed on (`super::instance`).
    Turn(Box<Turn>),
    ReadInstance(u128),
    ReadInstanceKey(u128),
    ReadInstanceFor(Vec<u128>, u128),
    ReadTurn(Vec<u128>, u128),
    ReadProcessPopulation(u128, Option<u64>),
    IndexProcessLife(Vec<super::LifeIndex>, Option<u128>),
    /// A secret set (`super::secret`).
    WriteSecret(Box<SecretRecord>),
    ReadSecret(SecretName),
    ListSecrets,
    /// A wait by the token its node ends it with, for the holder whose
    /// claims are its node's (empty for none), each it watches with where it
    /// was last seen, for at most so many nanoseconds, answered with up to
    /// so many of what is due in each queue that moved (`super::watch`).
    Wait(u128, String, Vec<Position>, u64, u32),
    /// The wait asked with this token ended, its waiter stopped.
    EndWait(u128),
    /// What a Message is acted on under its claim: its place in a queue,
    /// its Journey, its Message and its Stream's record (`super::claimed`).
    ReadClaimed(u128, u64, XmipJourneyId),
    /// A claim for so many nanoseconds, asked ahead of its sync: answered
    /// twice, the claim once readable and, where it was taken, a second
    /// frame once it is durable or why it is not (`Answer::Kept`).
    ClaimAhead(Claim, u64),
    /// An operator's act asked of the node it names (`super::act`).
    AskAct(Box<ActRecord>),
    /// An act, by its identifier, decided once: its outcome and its node's
    /// sentence.
    DecideAct(u128, ActOutcome, String),
    /// The acts asked of a node after a place, so many at most, or only
    /// those still asked.
    ReadActs(String, u64, u32, bool),
    /// A node's membership row written (`super::membership`).
    WriteMember(Box<MemberRecord>),
    /// A change of the debugger ([`debugger::Change`]).
    ChangeDebugger(Box<debugger::Change>),
    /// The debugger as it stands, with the paused Journeys asked for.
    ReadDebugger(debugger::Read),
    /// The members now: each node's latest row.
    ReadMembers,
    /// A sequence's first places, answered once the write that last moved
    /// its head is durable on the Storage node (`super::Head`).
    ReadHead(u128, u32),
    /// Who follows the Storage node now, as its primary counts each standby
    /// (`super::standby::followers`): asked once a wait says it changed.
    Standbys,
    /// A step a Message took, by its identifier (`super::hop`).
    ReadCheckpoint([u8; 32]),
    ReadHop(u128),
    /// What a node counted across the firewall written (`super::crossing`).
    WriteCrossings(Vec<super::CrossingRecord>),
    /// Every crossing record.
    ReadCrossings,
    TurnSummary(String, Option<u128>),
}

impl Form for Request {
    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::WriteChunk(chunk) => {
                out.byte(1);
                chunk.write(out);
            }
            Self::TurnSummary(location, delivered) => {
                out.byte(70);
                codec::field::text(out, location);
                codec::field::optional(out, delivered.as_ref(), |out, id| {
                    out.u128_be(*id);
                });
            }
            Self::ReadChunk(stream, index) => {
                out.byte(2);
                out.u128_be(stream.value());
                out.u32_be(*index);
            }
            Self::WriteMessage(message) => {
                out.byte(3);
                message.write(out);
            }
            Self::HasPublication(id) => {
                out.byte(71);
                out.u128_be(id.value());
            }
            Self::ReadMessage(id) => {
                out.byte(4);
                out.u128_be(id.value());
            }
            Self::WriteJourney(journey) => {
                out.byte(5);
                journey.write(out);
            }
            Self::ReadJourney(id) => {
                out.byte(6);
                out.u128_be(id.value());
            }
            Self::Claim(claim, lease) | Self::Reserve(claim, lease) => {
                out.byte(if matches!(self, Self::Reserve(..)) {
                    72
                } else {
                    7
                });
                claim.write(out);
                out.u64_be(*lease);
            }
            Self::Renew(claims, lease) => {
                out.byte(8);
                claims.write(out);
                out.u64_be(*lease);
            }
            Self::Release(claim) => {
                out.byte(9);
                claim.write(out);
            }
            Self::HandOn(hand_on) => {
                out.byte(10);
                hand_on.write(out);
            }
            Self::WriteAudit(entry) => {
                out.byte(11);
                entry.write(out);
            }
            Self::KeepAudit(most, chunk) => {
                out.byte(12);
                out.u32_be(*most);
                out.u64_be(*chunk);
            }
            Self::ReadKeptAudit(id) => {
                out.byte(13);
                out.u128_be(id.value());
            }
            Self::WriteScopePause(pause) => {
                out.byte(14);
                pause.write(out);
            }
            Self::ReadScopePauses(node) => {
                out.byte(15);
                codec::field::text(out, node);
            }
            Self::RemoveScopePause(pause) => {
                out.byte(16);
                out.u128_be(*pause);
            }
            Self::WriteSubscriptionState(state) => {
                out.byte(91);
                state.write(out);
            }
            Self::ReadSubscriptionState(id) => {
                out.byte(92);
                out.u128_be(*id);
            }
            Self::ReadCheckpoint(key) => {
                out.byte(84);
                out.extend_from_slice(key);
            }
            Self::ReceiveInput(input) => source::append(out, input),
            Self::PublishSource(source, digest, input, publication) => {
                source::write(out, source.as_ref(), digest, input.as_ref(), publication);
            }
            Self::PublishInputs(inputs) => source::write_batch(out, inputs),
            Self::Publish(publication) => {
                out.byte(17);
                publication.write(out);
            }
            Self::ReadHeld(queue, from, most) => {
                out.byte(18);
                out.u128_be(*queue);
                out.u64_be(*from);
                out.u32_be(*most);
            }
            Self::ReadDead(queue, from, most) => {
                out.byte(19);
                out.u128_be(*queue);
                out.u64_be(*from);
                out.u32_be(*most);
            }
            Self::ReadDeadMessage(queue, message) => {
                out.byte(20);
                out.u128_be(*queue);
                out.u128_be(message.value());
            }
            Self::Replay(replay) => {
                out.byte(21);
                replay.write(out);
            }
            // Numbered from 22 on.
            _ => self.write_late(out),
        }
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(match cursor.byte()? {
            1 => Self::WriteChunk(XmipStreamChunk::read(cursor)?),
            70 => Self::TurnSummary(
                codec::field::read_text(cursor)?,
                codec::field::read_optional(cursor, Cursor::u128_be)?,
            ),
            2 => Self::ReadChunk(XmipStreamId::new(cursor.u128_be()?), cursor.u32_be()?),
            3 => Self::WriteMessage(XmipMessageRecord::read(cursor)?),
            84 => Self::ReadCheckpoint(super::stream::read_digest(cursor)?),
            tag @ 79..=83 => source::input(tag, cursor)?,
            tag @ (75..=78 | 85..=88) => source::read(tag, cursor)?,
            source::BATCH => source::read_batch(cursor)?,
            71 => Self::HasPublication(XmipMessageId::new(cursor.u128_be()?)),
            4 => Self::ReadMessage(XmipMessageId::new(cursor.u128_be()?)),
            5 => Self::WriteJourney(XmipJourneyRecord::read(cursor)?),
            6 => Self::ReadJourney(XmipJourneyId::new(cursor.u128_be()?)),
            7 => Self::Claim(Claim::read(cursor)?, cursor.u64_be()?),
            72 => Self::Reserve(Claim::read(cursor)?, cursor.u64_be()?),
            8 => Self::Renew(Vec::read(cursor)?, cursor.u64_be()?),
            9 => Self::Release(Claim::read(cursor)?),
            10 => Self::HandOn(HandOn::read(cursor)?),
            11 => Self::WriteAudit(AuditEntry::read(cursor)?),
            12 => Self::KeepAudit(cursor.u32_be()?, cursor.u64_be()?),
            13 => Self::ReadKeptAudit(AuditId::new(cursor.u128_be()?)),
            14 => Self::WriteScopePause(ScopePauseRecord::read(cursor)?),
            15 => Self::ReadScopePauses(codec::field::read_text(cursor)?),
            16 => Self::RemoveScopePause(cursor.u128_be()?),
            91 => Self::WriteSubscriptionState(SubscriptionStateRecord::read(cursor)?),
            92 => Self::ReadSubscriptionState(cursor.u128_be()?),
            17 => Self::Publish(Box::new(Publication::read(cursor)?)),
            18 => Self::ReadHeld(cursor.u128_be()?, cursor.u64_be()?, cursor.u32_be()?),
            19 => Self::ReadDead(cursor.u128_be()?, cursor.u64_be()?, cursor.u32_be()?),
            20 => Self::ReadDeadMessage(cursor.u128_be()?, XmipMessageId::new(cursor.u128_be()?)),
            21 => Self::Replay(Box::new(Replay::read(cursor)?)),
            // Numbered from 22 on.
            number => Self::read_late(number, cursor)?,
        })
    }
}

/// Keep the original frame for ordinary records. Large decisions use consecutive
/// pages on the same connection. No operation runs until its last page arrives.
pub(crate) fn send(connection: &mut impl Write, record: &impl Form) -> io::Result<()> {
    sent(connection, record).map(|_| ())
}

/// Count logical bytes once, independent of how many frames carried them.
pub(crate) fn sent(connection: &mut impl Write, record: &impl Form) -> io::Result<usize> {
    let bytes = record.bytes();
    pages::send(connection, &bytes, net::MAX_BODY)?;
    Ok(bytes.len())
}

/// Keep small replica writes together. Flush before a large write rather than
/// retaining the whole replication turn in a second buffer.
pub(crate) fn appended(
    connection: &mut impl Write,
    out: &mut Vec<u8>,
    bytes: &[u8],
) -> io::Result<usize> {
    if out.len().saturating_add(bytes.len()).saturating_add(4) > WINDOW && !out.is_empty() {
        connection.write_all(out)?;
        out.clear();
    }
    if bytes.len() > WINDOW {
        send_parts(connection, &[bytes], net::MAX_BODY)?;
    } else {
        net::frame::append(out, bytes).map_err(failed)?;
    }
    Ok(bytes.len())
}

/// End of input between decisions is clean. End of input between pages is an error.
pub(crate) fn receive<T: Form>(connection: &mut impl Read) -> io::Result<Option<T>> {
    pages::receive(connection, net::MAX_BODY)
}

/// A frame's failure as the connection's error, its kind kept where it
/// was the connection's.
fn failed(error: net::NetError) -> io::Error {
    io::Error::new(error.io.unwrap_or(io::ErrorKind::Other), error.message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{AuditFacts, XmipJourneyFacts, XmipMessageFacts};
    use crate::storage::{DeadEntry, DeadQueue, FailedQueue, HeldQueue, Replayed};
    use std::assert_matches;
    use std::time::Duration;

    /// The hand-on of a send of the Message `claim` names, delivered.
    fn delivered(claim: &Claim) -> HandOn {
        HandOn {
            claim: claim.clone(),
            result: XmipJourneyRecord {
                journey: claim.journey,
                body: b"delivered".to_vec(),
                facts: XmipJourneyFacts::default(),
            },
            messages: Vec::new(),
            next: Vec::new(),
            leaves: vec![7],
            queued: Vec::new(),
            requeued: Vec::new(),
            failed: None,
            cleared: vec![7],
            waits: Some(super::super::Wait {
                queue: 7,
                after_nanos: 1,
            }),
            kept_for_nanos: None,
            audit: None,
            hop: None,
        }
    }

    /// The claim the requests and answers below are of, `holder`'s.
    fn claimed(holder: String) -> Claim {
        Claim {
            journey: XmipJourneyId::new(5),
            holder,
            token: 9,
            until_unix_nanos: 0,
            fence: 0,
        }
    }

    /// A request of each kind of record a node and Storage hand each other.
    fn requests(claim: &Claim) -> Vec<Request> {
        vec![
            Request::claim(claim.clone(), Duration::from_secs(30)),
            Request::Reserve(claim.clone(), u64::MAX),
            Request::renew(vec![claim.clone(), claim.clone()], Duration::from_secs(30)),
            Request::Release(claim.clone()),
            Request::ReadChunk(XmipStreamId::new(1), 2),
            Request::ReadCheckpoint([9; 32]),
            Request::PublishSource(
                Some(crate::storage::Receipt {
                    source: [7; 32],
                    kept: Duration::from_hours(24),
                }),
                [8; 32],
                Some(crate::storage::XmipReceiveStreams {
                    original: XmipStreamId::new(1),
                    converted: None,
                    received: Some(XmipMessageId::new(2)),
                    checkpoint: Some(Box::new(([9; 32], "1740315296000-72".into()))),
                }),
                Box::new(crate::storage::SourceWrite::Seal(XmipMessageId::new(1), 5)),
            ),
            Request::PublishInputs(vec![crate::storage::BatchInput {
                digest: [8; 32],
                streams: crate::storage::XmipReceiveStreams {
                    original: XmipStreamId::new(1),
                    converted: None,
                    received: None,
                    checkpoint: None,
                },
                write: crate::storage::SourceWrite::Seal(XmipMessageId::new(1), 5),
            }]),
            Request::KeepAudit(64, 4096),
            Request::TurnSummary(claim.holder.clone(), None),
            Request::TurnSummary(claim.holder.clone(), Some(u128::MAX)),
            Request::ReadHeld(7, 2, 64),
            Request::ReadHead(7, 2),
            Request::ReadFailed(7, 2, 64),
            Request::ReadDue(7, DuePart::Waiting, (3, 2), 64),
            Request::HandOn(delivered(claim)),
            Request::WriteScopePause(ScopePauseRecord::default()),
            Request::ReadScopePauses("a node".to_string()),
            Request::RemoveScopePause(3),
            Request::WriteSubscriptionState(SubscriptionStateRecord::default()),
            Request::ReadSubscriptionState(4),
            Request::Publish(Box::new(Publication {
                message: XmipMessageRecord {
                    message: XmipMessageId::new(1),
                    body: b"order".to_vec(),
                    facts: XmipMessageFacts::default(),
                },
                journeys: Vec::new(),
                held: Vec::new(),
                dead: None,
                audit: AuditEntry {
                    id: AuditId::new(2),
                    body: b"published".to_vec(),
                    audited: None,
                    facts: AuditFacts::default(),
                },
                claims: vec![claim.clone()],
                lease_nanos: 30_000_000_000,
                hop: None,
            })),
            Request::ReadDead(7, 2, 64),
            Request::ReadDeadMessage(7, XmipMessageId::new(1)),
            Request::Replay(Box::new(Replay {
                queue: 7,
                message: XmipMessageId::new(1),
                journeys: Vec::new(),
                held: Vec::new(),
                audit: AuditEntry {
                    id: AuditId::new(3),
                    body: b"replayed".to_vec(),
                    audited: None,
                    facts: AuditFacts::default(),
                },
            })),
            Request::Query(Query {
                ask: super::super::Ask::MessagesFromParty {
                    party: "partner-x".to_string(),
                    created: super::super::Span::ALL,
                },
                most: 64,
                newest_first: true,
            }),
        ]
    }

    /// An answer of each kind.
    fn answers(claim: &Claim) -> Vec<Answer> {
        vec![
            Answer::Claim(Some(claim.clone())),
            Answer::Remaining(u64::MAX),
            Answer::Claims(vec![claim.clone()]),
            Answer::Refused("rocksdb record".to_string(), "its tag".to_string()),
            Answer::Count(3),
            Answer::Held(HeldQueue {
                first: 1,
                next: 2,
                count: 1,
                held: Vec::new(),
                read_unix_nanos: 3,
            }),
            Answer::DeadQueue(DeadQueue::default()),
            Answer::FailedQueue(FailedQueue::default()),
            Answer::DueQueue(crate::storage::DueQueue {
                retrying: 4,
                next_due_unix_nanos: Some(9),
                read_unix_nanos: 5,
                ..crate::storage::DueQueue::default()
            }),
            Answer::Dead(DeadEntry::Replayed),
            Answer::Replayed(Replayed::Before),
            Answer::Records(vec![1, 2, 3]),
        ]
    }

    /// The layout the requests and answers above are written in, held to the
    /// number both ends say ([`super::super::server::ALPN`]): a layout that
    /// changes fails here, naming what to do. The schema is held the same
    /// way by its releases (`schema::upgrade::RELEASED`; open problem 704).
    #[test]
    fn the_layout_is_the_one_recorded_for_the_protocols_number() {
        const RECORDED: (&[u8], &str) = (
            b"xmip-storage/1",
            "cfc78dfcf1ec54735e0d11c9d0535977b07eea962fcec4b3133e34fc7b29f1ff",
        );
        let claim = claimed("holder".to_string());
        let mut out = Vec::new();
        for request in requests(&claim) {
            out.extend(request.bytes());
        }
        for answer in answers(&claim) {
            out.extend(answer.bytes());
        }
        let layout = codec::hex::encode(&codec::digest::sha256(&out));
        assert_eq!(
            (super::super::server::ALPN, layout.as_str()),
            RECORDED,
            "the layout of the Storage wire changed: before the first release record the new one \
             here; after it raise ALPN's number too, so two builds refuse each other in words"
        );
    }

    #[test]
    fn a_request_and_an_answer_cross_a_frame_as_they_were() {
        let claim = claimed(configure::fixture::test_cluster().node_scope(0));
        let requests = requests(&claim);
        let mut wire = Vec::new();
        for request in &requests {
            send(&mut wire, request).expect("sent");
        }
        let mut reading = wire.as_slice();
        for request in requests {
            let back: Request = receive(&mut reading).expect("read").expect("a frame");
            assert_eq!(back, request);
        }
        assert_eq!(receive::<Request>(&mut reading).expect("clean"), None);
        for answer in answers(&claim) {
            assert_eq!(Answer::from_bytes(&answer.bytes()).expect("answer"), answer);
        }
    }

    #[test]
    fn a_wait_on_queues_and_its_answer_cross_a_frame_as_they_were() {
        use super::super::watch::{Moved, Watched};
        let seen = [
            Position::queue(7, 3),
            Position::queue(9, 0),
            Position {
                watched: Watched::Head(5),
                at: 2,
            },
            Position {
                watched: Watched::Instance(u128::MAX),
                at: 4,
            },
            Position {
                watched: Watched::Key(6),
                at: 0,
            },
        ];
        let holder = configure::fixture::test_cluster().node_scope(0);
        let request = Request::wait(
            (u128::MAX - 5, Some(holder.as_str())),
            &seen,
            (Duration::from_secs(1), 64),
        );
        assert_eq!(request.operation(), ("read", "wait_queues"));
        let ended = Request::EndWait(u128::MAX - 5);
        assert_eq!(ended.operation(), ("read", "end_wait"));
        for request in [request, ended] {
            assert_eq!(
                Request::from_bytes(&request.bytes()).expect("read"),
                request
            );
        }
        let due = crate::storage::DueQueue {
            retrying: 1,
            read_unix_nanos: 5,
            ..crate::storage::DueQueue::default()
        };
        for answer in [
            Answer::Moved(vec![
                Moved {
                    position: Position::queue(7, 4),
                    due: Some(due),
                },
                Moved {
                    position: seen[2],
                    due: None,
                },
            ]),
            Answer::Moved(Vec::new()),
        ] {
            assert_eq!(Answer::from_bytes(&answer.bytes()).expect("read"), answer);
        }
    }

    #[test]
    fn a_private_batch_renewal_names_its_parent_across_the_wire() {
        let request = Request::RenewRecords(XmipMessageId::new(42));
        assert_eq!(request.operation(), ("write", "renew-records"));
        assert_eq!(
            Request::from_bytes(&request.bytes()).expect("read"),
            request
        );
    }

    #[test]
    fn a_read_under_a_claim_and_its_answer_cross_a_frame_as_they_were() {
        let request = Request::ReadClaimed(7, 3, XmipJourneyId::new(u128::MAX - 1));
        assert_eq!(request.operation(), ("read", "read_claimed"));
        assert_eq!(
            Request::from_bytes(&request.bytes()).expect("read"),
            request
        );
        let claimed = super::super::Claimed {
            journey: Some(XmipJourneyRecord {
                journey: XmipJourneyId::new(4),
                body: b"to send".to_vec(),
                facts: XmipJourneyFacts::default(),
            }),
            ..super::super::Claimed::default()
        };
        let answer = Answer::Claimed(Box::new(claimed));
        assert_eq!(Answer::from_bytes(&answer.bytes()).expect("read"), answer);
    }

    #[test]
    fn a_claim_asked_ahead_and_its_second_frame_cross_a_frame_as_they_were() {
        let claim = Claim::asked(XmipJourneyId::new(5), "edge-01", 9);
        let request = Request::claim_ahead(claim, Duration::from_secs(30));
        assert_eq!(
            request.operation(),
            ("write", "claim"),
            "admitted as a claim"
        );
        assert_eq!(
            Request::from_bytes(&request.bytes()).expect("read"),
            request
        );
        for answer in [Answer::Kept(None), Answer::Kept(Some("the disk".into()))] {
            assert_eq!(Answer::from_bytes(&answer.bytes()).expect("read"), answer);
        }
    }

    #[test]
    fn a_stream_s_record_and_its_last_chunk_cross_a_frame_as_they_were() {
        let record = XmipStreamRecord {
            stream: XmipStreamId::new(1),
            length: 5,
            chunks: 1,
            digest: [3; super::super::DIGEST],
            written_unix_nanos: 2,
        };
        let last = XmipStreamChunk {
            stream: XmipStreamId::new(1),
            index: 0,
            bytes: b"order".to_vec(),
        };
        for request in [
            Request::WriteStream(last, record),
            Request::ReadStream(XmipStreamId::new(1)),
            Request::ReadKeptAuditChunk(AuditId::new(2), Some(XmipStreamId::new(1)), 3),
            Request::ReadKeptAuditChunk(AuditId::new(2), None, 3),
            Request::ReadKeptAuditStream(AuditId::new(2), XmipStreamId::new(1)),
            Request::ArchivedAudit("cluster/node".to_string()),
            Request::WriteAudit(AuditEntry {
                id: AuditId::new(2),
                body: b"published".to_vec(),
                audited: Some(super::super::Audited {
                    message: b"order".to_vec(),
                    streams: vec![XmipStreamId::new(1)],
                }),
                facts: AuditFacts::default(),
            }),
        ] {
            assert_eq!(
                Request::from_bytes(&request.bytes()).expect("read"),
                request
            );
        }
        for answer in [Answer::Stream(Some(record)), Answer::Stream(None)] {
            assert_eq!(Answer::from_bytes(&answer.bytes()).expect("read"), answer);
        }
    }

    #[test]
    fn an_instance_lookup_and_its_selected_record_cross_the_wire() {
        assert_eq!(
            Request::ReadTurn(vec![1], 3).operations(),
            [
                Some(("read", "read_heads")),
                Some(("read", "read_instance_for")),
                None
            ]
        );
        for request in [
            Request::HasPublication(XmipMessageId::new(77)),
            Request::ReadTurn(vec![1, 2], 3),
            Request::ReadInstanceFor(vec![1, 2], 3),
            Request::ReadInstanceFor(vec![], 3),
            Request::ReadProcessPopulation(4, None),
            Request::ReadProcessPopulation(4, Some(9)),
            Request::IndexProcessLife(Vec::new(), Some(4)),
            Request::IndexProcessLife(
                vec![super::super::LifeIndex {
                    instance: 9,
                    over: 7,
                    life: super::super::InstanceLife::default(),
                }],
                None,
            ),
        ] {
            assert_eq!(
                Request::from_bytes(&request.bytes()).expect("request"),
                request
            );
        }
        let record = super::super::InstanceRecord {
            instance: 2,
            work_process: "Orders".to_string(),
            turns: 4,
            ended: false,
            body: vec![1, 2],
            updated_unix_nanos: 7,
        };
        for answer in [
            Answer::TurnRead(Box::new(super::super::TurnRead::Ready(
                2,
                Some(record.clone()),
                vec![3],
            ))),
            Answer::TurnRead(Box::new(super::super::TurnRead::Behind { queue: 4, at: 5 })),
            Answer::InstanceFor(3, None),
            Answer::InstanceFor(2, Some(Box::new(record))),
            Answer::ProcessPopulation(None),
            Answer::ProcessPopulation(Some(Box::default())),
        ] {
            assert_eq!(Answer::from_bytes(&answer.bytes()).expect("answer"), answer);
        }
    }

    #[test]
    fn batched_head_requests_and_answers_cross_the_wire() {
        for request in [
            Request::ReadHeads(vec![], 0),
            Request::ReadHeads(vec![1, 2, 1], 1),
        ] {
            assert_eq!(
                Request::from_bytes(&request.bytes()).expect("request"),
                request
            );
            let bytes = request.bytes();
            for cut in 0..bytes.len() {
                assert!(Request::from_bytes(&bytes[..cut]).is_err());
            }
        }
        for answer in [
            Answer::Heads(vec![]),
            Answer::Heads(vec![HeldQueue::default()]),
        ] {
            assert_eq!(Answer::from_bytes(&answer.bytes()).expect("answer"), answer);
        }
    }

    #[test]
    fn a_frame_cut_short_or_numbered_for_nothing_is_refused() {
        let mut wire = Vec::new();
        send(&mut wire, &Request::KeepAudit(1, 4096)).expect("sent");
        let cut = &wire[..wire.len() - 1];
        assert_matches!(receive::<Request>(&mut &cut[..]), Err(_));
        let nothing = [0, 0, 0, 1, 99];
        assert_matches!(receive::<Request>(&mut &nothing[..]), Err(_));
        let huge = (u32::MAX).to_be_bytes();
        assert_matches!(receive::<Request>(&mut &huge[..]), Err(_));
    }
}
