//! A record's fields laid out: every single value of a Journey, a Message
//! and an audit record, which their tables keep in columns of their own, in
//! the clear, beside the sealed body (proposed 2026-10-09; the owner, the
//! same day: *Store it in the clear*, *All columns shall be laid out*).
//!
//! **The writer says them, Xmip Storage keeps them.** A body is the step's
//! own serialization, which Xmip Storage keeps byte for byte and does not
//! read; the fields travel beside it, typed, filled by the writer from the
//! object the body is the serialization of — the runtime's Journey, Message
//! and audit record, each in one place. A list — a
//! Message's Sections and context, an audit record's properties — stays in
//! the body alone. The times are Xmip Storage's own: when it first wrote
//! the record and when it last did, on its clock, the one every claim is
//! decided by, so what a caller sends there is replaced
//! ([`super::columns`]).

use codec::cursor::Cursor;
use codec::field;
use codec::form::Form;
use codec::writer::ByteWriter;
use xcore::Word;

mod audit;
pub use audit::AuditFacts;

/// A Journey's fields, as its record is written.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct XmipJourneyFacts {
    /// The Xmip Journey it came from.
    pub previous_journey: Option<u128>,
    /// What caused it: the Subscription that matched, and the Work Process
    /// it started where it started one.
    pub subscription: Option<String>,
    pub cause_work_process: Option<String>,
    /// How many links back to a Journey nothing caused.
    pub depth: u32,
    /// The Send Port it leads to, where it leads to one.
    pub send_port: Option<String>,
    /// The Xmip Message it was opened over.
    pub message: Option<u128>,
    /// The Xmip Message its Xmip Stream was received as, where that holds a
    /// place in a sequence end to end (`super::origin`).
    pub origin: Option<u128>,
    /// The delivery by a Send Port Group naming a Correlation it is a
    /// member of (`super::origin`).
    pub group_delivery: Option<u128>,
    /// When Xmip Storage wrote it, in nanoseconds since the Unix epoch:
    /// Xmip Storage's to set.
    pub created_unix_nanos: u64,
}

/// An entry's fields, as its record is written: where its Xmip Journey stands
/// once it is.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct XmipJourneyEntryFacts {
    /// The state, by its word (`XmipJourneyState::word`).
    pub state: String,
    /// The Work Process it is in.
    pub work_process: Option<String>,
    /// Its active Send Location, by its place in the Send Port's order, and
    /// how often it has been tried.
    pub send_location: u32,
    pub attempts: u32,
    /// The Xmip Message it stands at.
    pub message: Option<u128>,
    /// Whether it still keeps its Xmip Stream's place in the sequences that
    /// holds end to end, where it holds any.
    pub open: bool,
    /// Whether it still keeps its delivery's place in its Send Port Group's
    /// sequence, where it is a member of one: not yet succeeded or failed,
    /// or failed where the Group's set blocks.
    pub group_open: bool,
    /// When Xmip Storage wrote it: Xmip Storage's to set.
    pub written_unix_nanos: u64,
}

/// A Message's fields, as its record is written.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct XmipMessageFacts {
    pub previous_message: Option<u128>,
    /// How many times its content or metadata changed since it was received.
    pub generation: u32,
    /// How it was made, and its treatment — priority, execution profile,
    /// durability — each by its word (`XmipMessageCreationSource::word` and its
    /// siblings): the program's own, which a record refers to and never copies.
    pub created_by: Word,
    pub priority: Word,
    pub execution_profile: Word,
    pub durability: Word,
    /// Its Sections' length together.
    pub size_bytes: u64,
    /// The Party it came from, as its context says.
    pub party: Option<String>,
    /// The contract its first Section is read by, and the Stream it is over.
    pub contract: Option<String>,
    pub stream: Option<u128>,
    /// When Xmip Storage first wrote it: Xmip Storage's to set.
    pub created_unix_nanos: u64,
}

pub(super) fn write_text_maybe(out: &mut Vec<u8>, text: Option<&str>) {
    out.byte(u8::from(text.is_some()));
    if let Some(text) = text {
        field::text(out, text);
    }
}

pub(super) fn read_text_maybe(cursor: &mut Cursor<'_>) -> codec::Result<Option<String>> {
    match cursor.byte()? {
        0 => Ok(None),
        _ => field::read_text(cursor).map(Some),
    }
}

pub(super) fn write_id_maybe(out: &mut Vec<u8>, id: Option<u128>) {
    out.byte(u8::from(id.is_some()));
    if let Some(id) = id {
        out.u128_be(id);
    }
}

pub(super) fn read_id_maybe(cursor: &mut Cursor<'_>) -> codec::Result<Option<u128>> {
    match cursor.byte()? {
        0 => Ok(None),
        _ => cursor.u128_be().map(Some),
    }
}

/// The most room `text` takes as [`field::text`] writes it: its length
/// at its longest, then itself. With [`word_maybe`] and [`ID_MAYBE`], what
/// each form's [`Form::capacity`] adds up, so its record is written in one
/// allocation, never grown from too little (2026-11-20).
pub(crate) fn word(text: &str) -> usize {
    codec::varint::MAX_LENGTH + text.len()
}

/// The most room `text` takes as `write_text_maybe` writes it.
pub(crate) fn word_maybe(text: Option<&String>) -> usize {
    1 + text.map_or(0, |text| word(text))
}

/// The room an identifier that may be absent takes (`write_id_maybe`).
const ID_MAYBE: usize = 17;

impl Form for XmipJourneyFacts {
    fn capacity(&self) -> usize {
        // Its four identifiers, its depth and its time.
        let fixed = 4 * ID_MAYBE + 4 + 8;
        let words = [
            &self.subscription,
            &self.cause_work_process,
            &self.send_port,
        ];
        fixed
            + words
                .iter()
                .map(|text| word_maybe(text.as_ref()))
                .sum::<usize>()
    }

    fn write(&self, out: &mut Vec<u8>) {
        write_id_maybe(out, self.previous_journey);
        write_text_maybe(out, self.subscription.as_deref());
        write_text_maybe(out, self.cause_work_process.as_deref());
        out.u32_be(self.depth);
        write_text_maybe(out, self.send_port.as_deref());
        write_id_maybe(out, self.message);
        write_id_maybe(out, self.origin);
        write_id_maybe(out, self.group_delivery);
        out.u64_be(self.created_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            previous_journey: read_id_maybe(cursor)?,
            subscription: read_text_maybe(cursor)?,
            cause_work_process: read_text_maybe(cursor)?,
            depth: cursor.u32_be()?,
            send_port: read_text_maybe(cursor)?,
            message: read_id_maybe(cursor)?,
            origin: read_id_maybe(cursor)?,
            group_delivery: read_id_maybe(cursor)?,
            created_unix_nanos: cursor.u64_be()?,
        })
    }
}

impl Form for XmipJourneyEntryFacts {
    fn capacity(&self) -> usize {
        // Its identifier, two counts, two flags and its time.
        ID_MAYBE + 2 * 4 + 2 + 8 + word(&self.state) + word_maybe(self.work_process.as_ref())
    }

    fn write(&self, out: &mut Vec<u8>) {
        field::text(out, &self.state);
        write_text_maybe(out, self.work_process.as_deref());
        out.u32_be(self.send_location);
        out.u32_be(self.attempts);
        write_id_maybe(out, self.message);
        out.byte(u8::from(self.open));
        out.byte(u8::from(self.group_open));
        out.u64_be(self.written_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            state: field::read_text(cursor)?,
            work_process: read_text_maybe(cursor)?,
            send_location: cursor.u32_be()?,
            attempts: cursor.u32_be()?,
            message: read_id_maybe(cursor)?,
            open: cursor.byte()? != 0,
            group_open: cursor.byte()? != 0,
            written_unix_nanos: cursor.u64_be()?,
        })
    }
}

impl Form for XmipMessageFacts {
    fn capacity(&self) -> usize {
        // Its two identifiers, its generation, its size and its time.
        let fixed = 2 * ID_MAYBE + 4 + 2 * 8;
        let words = [
            &self.created_by,
            &self.priority,
            &self.execution_profile,
            &self.durability,
        ];
        fixed
            + words.iter().map(|text| word(text)).sum::<usize>()
            + word_maybe(self.party.as_ref())
            + word_maybe(self.contract.as_ref())
    }

    fn write(&self, out: &mut Vec<u8>) {
        write_id_maybe(out, self.previous_message);
        out.u32_be(self.generation);
        for word in [
            &self.created_by,
            &self.priority,
            &self.execution_profile,
            &self.durability,
        ] {
            field::text(out, word);
        }
        out.u64_be(self.size_bytes);
        write_text_maybe(out, self.party.as_deref());
        write_text_maybe(out, self.contract.as_deref());
        write_id_maybe(out, self.stream);
        out.u64_be(self.created_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            previous_message: read_id_maybe(cursor)?,
            generation: cursor.u32_be()?,
            created_by: field::read_text(cursor)?.into(),
            priority: field::read_text(cursor)?.into(),
            execution_profile: field::read_text(cursor)?.into(),
            durability: field::read_text(cursor)?.into(),
            size_bytes: cursor.u64_be()?,
            party: read_text_maybe(cursor)?,
            contract: read_text_maybe(cursor)?,
            stream: read_id_maybe(cursor)?,
            created_unix_nanos: cursor.u64_be()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::stream::DIGEST;

    #[test]
    fn every_field_comes_back_from_its_bytes_as_it_was() {
        let journey = XmipJourneyFacts {
            previous_journey: Some(7),
            subscription: Some("billing".to_string()),
            cause_work_process: None,
            depth: 1,
            send_port: Some("Billing".to_string()),
            message: Some(8),
            origin: Some(11),
            group_delivery: Some(12),
            created_unix_nanos: 9,
        };
        assert_eq!(
            XmipJourneyFacts::from_bytes(&journey.bytes()).expect("read"),
            journey
        );
        let entry = XmipJourneyEntryFacts {
            state: "Failed".to_string(),
            work_process: Some("Approval".to_string()),
            send_location: 1,
            attempts: 2,
            message: Some(8),
            open: true,
            group_open: true,
            written_unix_nanos: 10,
        };
        assert_eq!(
            XmipJourneyEntryFacts::from_bytes(&entry.bytes()).expect("read"),
            entry
        );
        let message = XmipMessageFacts {
            previous_message: None,
            generation: 1,
            created_by: "Receive".into(),
            priority: "Normal".into(),
            execution_profile: "Business".into(),
            durability: "Recoverable".into(),
            size_bytes: 3,
            party: Some("partner-x".to_string()),
            contract: Some("Order".to_string()),
            stream: Some(4),
            created_unix_nanos: 5,
        };
        assert_eq!(
            XmipMessageFacts::from_bytes(&message.bytes()).expect("read"),
            message
        );
        let audit = AuditFacts {
            occurred_unix_nanos: 1,
            action: "publish".to_string(),
            phase: "finished".to_string(),
            severity: "information".to_string(),
            failed: true,
            text: Some("refused".to_string()),
            program: "xmip-service".to_string(),
            host: "a host".to_string(),
            process: 4711,
            artifact_kind: Some("ReceiveLocation".to_string()),
            journey: Some(2),
            node: Some(configure::fixture::test_cluster().node(0).name.clone()),
            writer: configure::fixture::test_cluster().node_scope(0),
            position: 5,
            previous: [6; DIGEST],
            digest: [7; DIGEST],
            body_length: 8,
            body_chunks: 1,
            body_digest: [9; DIGEST],
            kept_unix_nanos: 3,
            ..AuditFacts::default()
        };
        assert_eq!(AuditFacts::from_bytes(&audit.bytes()).expect("read"), audit);
    }
}
