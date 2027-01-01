//! Each laid-out record's row: the values of its table's columns besides
//! its key and its body, by the names the schema gives them
//! (`super::schema::searchable`), in the clear, and the times Xmip Storage
//! sets as it writes it ([`super::columns`]).

use codec::form::Form;

use super::audited::XmipKeptStream;
use super::dead::Dead;
use super::failed::Failed;
use super::hold::Held;
use super::journey::XmipJourneyStandingRecord;
use super::kept_audit::KeptAudit;
use super::record::{XmipJourneyEntryRecord, XmipJourneyRecord, XmipMessageRecord};

/// A value of a column: a time, a count, a flag, words, an identifier or
/// bytes, each as it is, read where the record holds it: a row is made of every
/// record written, and its keys are all that is kept of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Value<'a> {
    Time(u64),
    Count(u64),
    Flag(bool),
    Text(&'a str),
    Id(u128),
    Bytes(&'a [u8]),
}

/// A record's columns, by name: `None` where it holds nothing there.
pub(crate) type Row<'a> = Vec<(&'static str, Option<Value<'a>>)>;

/// A record its table lays out in columns.
pub(crate) trait Columned: Form {
    /// What its index entries find: its identifier.
    fn id(&self) -> u128;

    /// Xmip Storage's own times set to `now` — or, where a time is the
    /// first write's, kept from `before`, the record it replaces.
    fn stamp(&mut self, now: u64, before: Option<&Self>);

    fn row(&self) -> Row<'_>;
}

/// A time in nanoseconds since the Unix epoch as a column keeps it: none
/// before the epoch.
pub(crate) fn nanos(time: i128) -> u64 {
    u64::try_from(time.max(0)).unwrap_or(u64::MAX)
}

fn time(nanos: u64) -> Value<'static> {
    Value::Time(nanos)
}

fn count(number: impl Into<u64>) -> Value<'static> {
    Value::Count(number.into())
}

pub(super) const fn text(text: &str) -> Value<'_> {
    Value::Text(text)
}

fn text_maybe(text: Option<&String>) -> Option<Value<'_>> {
    text.map(|text| Value::Text(text))
}

fn id(id: Option<u128>) -> Option<Value<'static>> {
    id.map(Value::Id)
}

impl Columned for XmipJourneyRecord {
    fn id(&self) -> u128 {
        self.journey.value()
    }

    fn stamp(&mut self, now: u64, before: Option<&Self>) {
        self.facts.created_unix_nanos = before.map_or(now, |b| b.facts.created_unix_nanos);
    }

    fn row(&self) -> Row<'_> {
        let facts = &self.facts;
        vec![
            ("created_at", Some(time(facts.created_unix_nanos))),
            ("previous_journey", id(facts.previous_journey)),
            ("subscription", text_maybe(facts.subscription.as_ref())),
            (
                "cause_work_process",
                text_maybe(facts.cause_work_process.as_ref()),
            ),
            ("depth", Some(count(facts.depth))),
            ("send_port", text_maybe(facts.send_port.as_ref())),
            ("message", id(facts.message)),
            ("origin", id(facts.origin)),
            ("group_delivery", id(facts.group_delivery)),
        ]
    }
}

impl Columned for XmipJourneyEntryRecord {
    /// Its Xmip Journey's: an entry is found by it and its number.
    fn id(&self) -> u128 {
        self.journey.value()
    }

    fn stamp(&mut self, now: u64, _: Option<&Self>) {
        self.facts.written_unix_nanos = now;
    }

    fn row(&self) -> Row<'_> {
        let facts = &self.facts;
        vec![
            ("number", Some(count(self.number))),
            ("written_at", Some(time(facts.written_unix_nanos))),
            ("state", Some(text(&facts.state))),
            ("work_process", text_maybe(facts.work_process.as_ref())),
            ("send_location", Some(count(facts.send_location))),
            ("attempts", Some(count(facts.attempts))),
            ("message", id(facts.message)),
            ("open", Some(Value::Flag(facts.open))),
            ("group_open", Some(Value::Flag(facts.group_open))),
        ]
    }
}

impl Columned for XmipJourneyStandingRecord {
    fn id(&self) -> u128 {
        self.journey.value()
    }

    fn stamp(&mut self, now: u64, _: Option<&Self>) {
        self.updated_unix_nanos = now;
    }

    fn row(&self) -> Row<'_> {
        vec![
            ("entries", Some(count(self.entries))),
            ("updated_at", Some(time(self.updated_unix_nanos))),
            ("state", Some(text(&self.state))),
            ("send_port", text_maybe(self.send_port.as_ref())),
            ("message", id(self.message)),
            ("origin", id(self.origin)),
            ("open", Some(Value::Flag(self.open))),
            ("group_delivery", id(self.group_delivery)),
            ("group_open", Some(Value::Flag(self.group_open))),
        ]
    }
}

impl Columned for XmipMessageRecord {
    fn id(&self) -> u128 {
        self.message.value()
    }

    fn stamp(&mut self, now: u64, before: Option<&Self>) {
        self.facts.created_unix_nanos = before.map_or(now, |b| b.facts.created_unix_nanos);
    }

    fn row(&self) -> Row<'_> {
        let facts = &self.facts;
        vec![
            ("created_at", Some(time(facts.created_unix_nanos))),
            ("previous_message", id(facts.previous_message)),
            ("generation", Some(count(facts.generation))),
            ("created_by", Some(text(&facts.created_by))),
            ("priority", Some(text(&facts.priority))),
            ("execution_profile", Some(text(&facts.execution_profile))),
            ("durability", Some(text(&facts.durability))),
            ("size_bytes", Some(count(facts.size_bytes))),
            ("party", text_maybe(facts.party.as_ref())),
            ("contract", text_maybe(facts.contract.as_ref())),
            ("stream", id(facts.stream)),
        ]
    }
}

impl Columned for Held {
    fn id(&self) -> u128 {
        self.hold.journey.value()
    }

    fn stamp(&mut self, now: u64, before: Option<&Self>) {
        self.held_unix_nanos = before.map_or(now, |b| b.held_unix_nanos);
    }

    fn row(&self) -> Row<'_> {
        vec![
            ("queue", Some(Value::Id(self.hold.queue))),
            ("sequence", Some(count(self.sequence))),
            ("held_at", Some(time(self.held_unix_nanos))),
            ("failed", Some(Value::Flag(self.failed))),
            ("due_at", Some(time(self.due_at()))),
        ]
    }
}

impl Columned for Dead {
    fn id(&self) -> u128 {
        self.message.message.value()
    }

    /// Nothing: an entry's time is its Publication's, which it carries.
    fn stamp(&mut self, _: u64, _: Option<&Self>) {}

    fn row(&self) -> Row<'_> {
        let entry = &self.message;
        vec![
            ("queue", Some(Value::Id(entry.queue))),
            ("sequence", Some(count(self.sequence))),
            ("stream", Some(Value::Id(entry.stream.value()))),
            ("node", Some(text(&entry.node))),
            ("receive_location", Some(text(&entry.location))),
            ("queued_at", Some(time(nanos(entry.received_unix_nanos)))),
        ]
    }
}

impl Columned for Failed {
    fn id(&self) -> u128 {
        self.journey.value()
    }

    /// Nothing: its time is set as it fails, in the hand-on's write.
    fn stamp(&mut self, _: u64, _: Option<&Self>) {}

    fn row(&self) -> Row<'_> {
        vec![
            ("queue", Some(Value::Id(self.queue))),
            ("sequence", Some(count(self.sequence))),
            ("place", Some(count(self.place))),
            ("reason", Some(text(&self.reason))),
            ("failed_at", Some(time(nanos(self.failed_unix_nanos)))),
        ]
    }
}

impl Columned for KeptAudit {
    fn id(&self) -> u128 {
        self.id.value()
    }

    fn stamp(&mut self, now: u64, before: Option<&Self>) {
        self.facts.kept_unix_nanos = before.map_or(now, |b| b.facts.kept_unix_nanos);
    }

    fn row(&self) -> Row<'_> {
        let facts = &self.facts;
        vec![
            ("occurred_at", Some(time(facts.occurred_unix_nanos))),
            ("kept_at", Some(time(facts.kept_unix_nanos))),
            ("action", Some(text(&facts.action))),
            ("phase", Some(text(&facts.phase))),
            ("severity", Some(text(&facts.severity))),
            ("failed", Some(Value::Flag(facts.failed))),
            ("message_text", text_maybe(facts.text.as_ref())),
            ("program", Some(text(&facts.program))),
            ("host", Some(text(&facts.host))),
            ("process", Some(count(facts.process))),
            ("location", text_maybe(facts.location.as_ref())),
            ("execution", id(facts.execution)),
            ("journey", id(facts.journey)),
            ("message", id(facts.message)),
            ("artifact_kind", text_maybe(facts.artifact_kind.as_ref())),
            ("artifact_name", text_maybe(facts.artifact_name.as_ref())),
            (
                "artifact_version",
                text_maybe(facts.artifact_version.as_ref()),
            ),
            ("node", text_maybe(facts.node.as_ref())),
            ("cluster", text_maybe(facts.cluster.as_ref())),
            ("writer", Some(text(&facts.writer))),
            ("position", Some(count(facts.position))),
            ("previous_digest", Some(Value::Bytes(&facts.previous))),
            ("digest", Some(Value::Bytes(&facts.digest))),
            ("body_length", Some(count(facts.body_length))),
            ("body_chunks", Some(count(facts.body_chunks))),
            ("body_digest", Some(Value::Bytes(&facts.body_digest))),
        ]
    }
}

impl Columned for XmipKeptStream {
    /// The audit record that carries it: what the index by its Stream finds.
    fn id(&self) -> u128 {
        self.audit.value()
    }

    /// Nothing: its times are the Stream's own record's.
    fn stamp(&mut self, _: u64, _: Option<&Self>) {}

    fn row(&self) -> Row<'_> {
        let stream = &self.stream;
        vec![
            ("stream", Some(Value::Id(stream.stream.value()))),
            ("length", Some(count(stream.length))),
            ("chunks", Some(count(stream.chunks))),
            ("digest", Some(Value::Bytes(&stream.digest))),
            ("written_at", Some(time(stream.written_unix_nanos))),
        ]
    }
}
