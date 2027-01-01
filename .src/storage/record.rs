//! What Xmip Storage keeps: the records its operations write and read, and
//! the one binary form each is written in — on the wire between a node and
//! a Storage node, and sealed in either database.
//!
//! Every record is keyed by a `UUIDv7` (`deployment-model.md` section 7,
//! *Record identifiers are `UUIDv7`*): a Stream chunk by its Stream and its
//! number in it, a Message, a Journey and an audit record by their
//! own identifiers, an entry of a Xmip Journey by its Xmip Journey and its
//! number, a claim by the Journey of the Message it is on. What a
//! Message's or a Journey's body holds is the step's serialization, which the
//! Ledger path decides; Xmip Storage keeps it as it is given, byte for byte.

use codec::cursor::Cursor;
use codec::field;
use codec::form::Form;
use codec::writer::ByteWriter;
use xcore::{SharedBytes, XmipJourneyId, XmipMessageId, XmipStreamId};

use super::facts::{XmipJourneyEntryFacts, XmipJourneyFacts, XmipMessageFacts};
use crate::PersistError;

/// A piece of a Stream: a Stream is written in chunks, never whole in
/// memory (`runtime-model.md` section 3, *Threads, pools and chunks*). A
/// Stream ends where it has no further chunk; its Message keeps its length,
/// which a reader holds what it read to (the owner, 2026-10-09).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XmipStreamChunk {
    pub stream: XmipStreamId,
    /// Its number in the Stream, from zero.
    pub index: u32,
    /// Shared with the Xmip Stream they are of, where it keeps them.
    pub bytes: SharedBytes,
}

/// A Message as a step wrote it to the Ledger.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XmipMessageRecord {
    pub message: XmipMessageId,
    pub body: Vec<u8>,
    /// What its table keeps of it in columns of their own (`super::facts`).
    pub facts: XmipMessageFacts,
}

/// A Xmip Journey as the Xmip Subscription that matched made it: written once
/// ([`super::journey`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XmipJourneyRecord {
    pub journey: XmipJourneyId,
    pub body: Vec<u8>,
    /// What its table keeps of it in columns of their own (`super::facts`).
    pub facts: XmipJourneyFacts,
}

/// One entry of a Xmip Journey: written once, under its number
/// ([`super::journey`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XmipJourneyEntryRecord {
    pub journey: XmipJourneyId,
    /// Its place among the entries of its Xmip Journey, from one.
    pub number: u32,
    pub body: Vec<u8>,
    /// What its table keeps of it in columns of their own (`super::facts`).
    pub facts: XmipJourneyEntryFacts,
}

/// A claim on a Message, by its Journey: who holds it, by which token, until when
/// (`runtime-model.md` section 3, *Work moves by claim*). The time is the
/// Storage node's, so no two claimants' clocks are compared.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    pub journey: XmipJourneyId,
    /// The node holding it: `xmip:///<cluster>/node/<name>`.
    pub holder: String,
    /// The claimant's own `UUIDv7` for this claim: a renewal, a release or a
    /// hand-on is the holder's only with it.
    pub token: u128,
    /// When it lapses, in nanoseconds since the Unix epoch.
    pub until_unix_nanos: i128,
    /// Its fencing token, Xmip Storage's to set as it takes the claim: the
    /// Storage epoch in the high 32 bits and how many holders the Message
    /// has had in the low 32, so it grows with every holder and every
    /// failover, and a write by a holder the claim has passed from is
    /// refused (the owner, 2026-10-27). Asked for, it is zero.
    pub fence: u64,
}

impl Claim {
    /// The claim on `journey` that `holder` asks for under `token`: its
    /// lapse and its fence are Xmip Storage's to set as it takes it.
    pub(crate) fn asked(journey: XmipJourneyId, holder: &str, token: u128) -> Self {
        Self {
            journey,
            holder: holder.to_string(),
            token,
            until_unix_nanos: 0,
            fence: 0,
        }
    }
}

/// A record that would not encode or decode, in words: what is not a
/// [`Form`]'s refusal. A refusal of one becomes a [`PersistError::Record`]
/// through `From`, once, where the bytes came in.
pub(crate) fn malformed(reason: impl Into<String>) -> PersistError {
    PersistError::Record {
        reason: reason.into(),
    }
}

impl Form for XmipStreamChunk {
    fn capacity(&self) -> usize {
        self.bytes.len() + 32
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.stream.value()).u32_be(self.index);
        field::counted(out, &self.bytes);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            stream: XmipStreamId::new(cursor.u128_be()?),
            index: cursor.u32_be()?,
            bytes: field::read_counted(cursor)?.to_vec().into(),
        })
    }
}

impl Form for XmipMessageRecord {
    /// Its identifier, its body counted and its facts at their longest
    /// (2026-11-20; until then 64 bytes for the facts, so it grew).
    fn capacity(&self) -> usize {
        16 + codec::varint::MAX_LENGTH + self.body.len() + self.facts.capacity()
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.message.value());
        field::counted(out, &self.body);
        self.facts.write(out);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            message: XmipMessageId::new(cursor.u128_be()?),
            body: field::read_counted(cursor)?.to_vec(),
            facts: XmipMessageFacts::read(cursor)?,
        })
    }
}

impl Form for XmipJourneyRecord {
    /// As a Message's record's (2026-11-20).
    fn capacity(&self) -> usize {
        16 + codec::varint::MAX_LENGTH + self.body.len() + self.facts.capacity()
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.journey.value());
        field::counted(out, &self.body);
        self.facts.write(out);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            journey: XmipJourneyId::new(cursor.u128_be()?),
            body: field::read_counted(cursor)?.to_vec(),
            facts: XmipJourneyFacts::read(cursor)?,
        })
    }
}

impl Form for XmipJourneyEntryRecord {
    /// As a Xmip Journey's record's.
    fn capacity(&self) -> usize {
        16 + 4 + codec::varint::MAX_LENGTH + self.body.len() + self.facts.capacity()
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.journey.value()).u32_be(self.number);
        field::counted(out, &self.body);
        self.facts.write(out);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            journey: XmipJourneyId::new(cursor.u128_be()?),
            number: cursor.u32_be()?,
            body: field::read_counted(cursor)?.to_vec(),
            facts: XmipJourneyEntryFacts::read(cursor)?,
        })
    }
}

impl Form for Claim {
    /// Its Journey, its holder, its token, its lease and its fence
    /// (2026-11-20).
    fn capacity(&self) -> usize {
        16 + super::facts::word(&self.holder) + 16 + 16 + 8
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.journey.value());
        field::text(out, &self.holder);
        out.u128_be(self.token)
            .i128_be(self.until_unix_nanos)
            .u64_be(self.fence);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            journey: XmipJourneyId::new(cursor.u128_be()?),
            holder: field::read_text(cursor)?,
            token: cursor.u128_be()?,
            until_unix_nanos: cursor.i128_be()?,
            // A claim kept before fences were written ends here: it was
            // taken with none (`versioned`: a value added is read as
            // nothing where a record written before lacks it).
            fence: if cursor.is_empty() {
                0
            } else {
                cursor.u64_be()?
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;

    fn claim() -> Claim {
        Claim {
            journey: XmipJourneyId::new(0x0199_0000_0000_7000_8000_0000_0000_0007),
            holder: configure::fixture::test_cluster().node_scope(0),
            token: 42,
            until_unix_nanos: -5,
            fence: 7,
        }
    }

    #[test]
    fn every_record_comes_back_from_its_bytes_as_it_was() {
        let chunk = XmipStreamChunk {
            stream: XmipStreamId::new(9),
            index: 3,
            bytes: b"<Order/>".to_vec().into(),
        };
        assert_eq!(
            XmipStreamChunk::from_bytes(&chunk.bytes()).expect("chunk"),
            chunk
        );
    }

    /// Each record a Message's batches write, written in the room its form
    /// says and never grown: a `Vec` made with room keeps that room while
    /// what is written fits, so more room than the form said is a record
    /// grown from too little (2026-11-20: a Message's, a Journey's and an
    /// audit record's each grew once or more, a claim's four times).
    #[test]
    fn each_record_of_a_message_is_written_in_the_room_its_form_says() {
        use super::super::audit_entry::AuditEntry;
        use super::super::audited::Audited;
        use super::super::claim::{Standing, Stored};
        use super::super::facts::AuditFacts;
        use xcore::AuditId;
        let words = |word: &str| word.repeat(3);
        let message = XmipMessageRecord {
            message: XmipMessageId::new(1),
            body: vec![7; 300],
            facts: XmipMessageFacts {
                created_by: words("Receive").into(),
                priority: words("Normal").into(),
                execution_profile: words("Business").into(),
                durability: words("Recoverable").into(),
                party: Some(words("partner-x")),
                stream: Some(4),
                ..XmipMessageFacts::default()
            },
        };
        let journey = XmipJourneyRecord {
            journey: XmipJourneyId::new(2),
            body: vec![8; 200],
            facts: XmipJourneyFacts {
                subscription: Some(words("billing")),
                send_port: Some(words("Billing")),
                message: Some(1),
                origin: Some(3),
                ..XmipJourneyFacts::default()
            },
        };
        let entry = XmipJourneyEntryRecord {
            journey: XmipJourneyId::new(2),
            number: 1,
            body: vec![8; 200],
            facts: XmipJourneyEntryFacts {
                state: words("Completed"),
                work_process: Some(words("Approval")),
                message: Some(1),
                ..XmipJourneyEntryFacts::default()
            },
        };
        let audit = Box::new(AuditEntry {
            id: AuditId::new(5),
            body: vec![9; 400],
            audited: Some(Audited {
                message: vec![1; 600],
                streams: vec![XmipStreamId::new(4), XmipStreamId::new(6)],
            }),
            facts: AuditFacts {
                action: words("publish"),
                program: words("xmip-service"),
                writer: configure::fixture::test_cluster().node_scope(0),
                node: Some(words("a node")),
                ..AuditFacts::default()
            },
        });
        let stored = Stored {
            claim: claim(),
            standing: Standing::Held,
            term: None,
        };
        let written = [
            (message.bytes(), message.capacity()),
            (journey.bytes(), journey.capacity()),
            (entry.bytes(), entry.capacity()),
            (audit.bytes(), Form::capacity(&audit)),
            (stored.bytes(), 1 + claim().capacity()),
        ];
        for (at, (bytes, room)) in written.into_iter().enumerate() {
            assert!(
                bytes.len() <= room,
                "record {at}: {} in {room}",
                bytes.len()
            );
            assert_eq!(bytes.capacity(), room, "record {at} grew");
        }
    }

    #[test]
    fn bytes_that_are_short_or_long_are_refused() {
        let bytes = claim().bytes();
        assert_matches!(Claim::from_bytes(&bytes[..bytes.len() - 1]), Err(_));
        let longer = [bytes.as_slice(), &[0]].concat();
        assert_matches!(Claim::from_bytes(&longer), Err(_));
    }
}
