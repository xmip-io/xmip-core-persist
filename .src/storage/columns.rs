//! The laid-out columns as Xmip Storage writes them: each record's times
//! set on Xmip Storage's clock, and, in the embedded engines, each of its
//! table's indexes kept as entries of its own, in the same write as the
//! record (proposed 2026-10-09).
//!
//! **One definition.** A table's columns and indexes are the schema's
//! (`super::schema::searchable`); a database server keeps them as columns
//! and indexes, and the embedded engines — key/value, with no columns —
//! keep each index as entries: a key of the index's number, its columns'
//! values in order and the record's identifier, and the identifier, sealed,
//! as the value ([`crate::EncryptedStore::apply_indexed`]). The smallest
//! faithful equivalent of an index: one range read finds what an index on
//! a server finds. The rest of a record's columns is a server's alone; the
//! embedded engines keep it in the sealed record.
//!
//! **In the clear, as on a server** (the owner, 2026-10-09: *Store it in
//! the clear*). An entry's key holds its values as the server's columns
//! do: an identifier as its sixteen bytes, words as their length and their
//! UTF-8, a time, a small number, a count or a flag big-endian, so it
//! sorts. An engine's files show what the indexes hold; the records stay
//! sealed.
//!
//! **Kept with the record.** A record written replaces the entries of the
//! one it replaces, and a record removed takes its entries with it, all in
//! its write: the record it replaces is read for them — a point read of one
//! key, which a server's `UPDATE` makes too.
mod ordered;
mod searched;

use super::row::{Columned, Row, Value};
use super::schema::{Database, Index, TABLES, Table};
use codec::writer::ByteWriter as _;
use std::borrow::Cow;
use std::hash::BuildHasherDefault;

use crate::encrypted_store::place::{PlaceMap, place};
use crate::{EncryptedStore, Engine, IndexEntry, PersistError, RecordChange};
use searched::{Searched, lay};

/// Where the audit database keeps an audit record the keeper
/// moved, by its identifier.
pub(crate) const KEPT_AUDIT: &str = "audit";

/// The table named `name` in `database`.
pub(crate) fn table(database: Database, name: &str) -> Option<&'static Table> {
    TABLES
        .iter()
        .find(|table| table.database == database && table.name == name)
}

/// The changes to the index entries of each record a batch laid out as it
/// made it — new, or over the record it replaces — by its place, as the
/// store seals it for (`super::commit::Batch`).
pub(crate) type Laid = PlaceMap<Vec<IndexEntry>>;

/// One database's laid-out tables, as its records are written and its
/// indexes read.
pub(crate) struct Columns {
    database: Database,
}

impl Columns {
    /// The tables of `database`.
    pub(crate) const fn of(database: Database) -> Self {
        Self { database }
    }

    /// `record`, of `kind`, written over `before`, the record it replaces —
    /// none where it is made new — stamped at `now`: the bytes to keep, and
    /// the changes to its table's index entries that go with it: each entry
    /// `before` has and `record` has not taken out, each `record` has and
    /// `before` has not put in, and none both have touched; none where its
    /// kind is not a searchable table's. Laid out from both as they are:
    /// nothing read, nothing decoded (2026-11-14, and a record replaced
    /// 2026-11-15).
    ///
    /// # Errors
    ///
    /// Where its table is not one the schema knows.
    pub(crate) fn laid<T: Columned>(
        &self,
        kind: &str,
        record: &mut T,
        before: Option<&T>,
        now: u64,
    ) -> Result<(Vec<u8>, Vec<IndexEntry>), PersistError> {
        let Some(searched) = Searched::of(self.database, kind) else {
            return Ok((record.bytes(), Vec::new()));
        };
        let table = searched.table();
        let gone = match before {
            Some(before) => self.entries(table, &before.row(), before.id())?,
            None => Vec::new(),
        };
        let (bytes, row, id) = lay(record, before, now);
        let kept = self.entries(table, &row, id)?;
        // Each key taken as it was made, never copied: those taken out
        // first, then those put in, none both have.
        let mut entries: Vec<IndexEntry> = Vec::with_capacity(gone.len() + kept.len());
        entries.extend(gone.into_iter().map(|key| (key, None)));
        let mut taken_out = entries.len();
        for key in kept {
            match entries[..taken_out].iter().position(|(was, _)| *was == key) {
                Some(both) => {
                    entries.remove(both);
                    taken_out -= 1;
                }
                None => entries.push((key, Some(id))),
            }
        }
        Ok((bytes, entries))
    }

    /// Whether `value`, a record of `kind`, is the one `kept` holds, whatever
    /// time Xmip Storage stamped that with.
    ///
    /// # Errors
    ///
    /// Where either is no record of its kind.
    pub(crate) fn same(&self, kind: &str, kept: &[u8], value: &[u8]) -> Result<bool, PersistError> {
        let Some(searched) = Searched::of(self.database, kind) else {
            return Ok(kept == value);
        };
        let (stamped, ()) = searched.stamped(value, None, 0, |_, _| ())?;
        let (kept, ()) = searched.stamped(kept, None, 0, |_, _| ())?;
        Ok(stamped == kept)
    }

    /// `changes` as they are written at `now` — each searchable record
    /// with Xmip Storage's times set — and the index entries that go with
    /// them: those of each record written, and the removal of those of
    /// each record it replaces or removes.
    ///
    /// # Errors
    ///
    /// Where a record it replaces cannot be read, or a record is not one.
    pub(crate) fn written<'a, E: Engine>(
        &self,
        store: &EncryptedStore<E>,
        changes: Vec<RecordChange<'a>>,
        now: u64,
    ) -> Result<(Vec<RecordChange<'a>>, Vec<IndexEntry>), PersistError> {
        let kept = |kind: &'a str, key: &[u8]| store.get(kind, key);
        self.written_over((changes, Laid::default()), now, kept)
    }

    /// As [`Columns::written`], each record a change replaces as `kept`
    /// says the store holds it: what a batch read of it already, read
    /// once (`super::commit::Batch::before`); and each record `laid` holds
    /// the index entries of — one the batch laid out as it made it, new or
    /// over the record it replaces (`super::commit::Batch::created`,
    /// `super::commit::Batch::replaced`) — kept as it is: its first change
    /// reads nothing it replaces and is not stamped again. Each record
    /// stamped where it is among `changes`, and the entries made in room
    /// for those laid out and a few more, never moved to another list nor
    /// grown one at a time (2026-11-20).
    ///
    /// # Errors
    ///
    /// As [`Columns::written`].
    pub(crate) fn written_over<'a>(
        &self,
        (mut changes, mut laid): (Vec<RecordChange<'a>>, Laid),
        now: u64,
        kept: impl Fn(&'a str, &[u8]) -> Result<Option<Vec<u8>>, PersistError>,
    ) -> Result<(Vec<RecordChange<'a>>, Vec<IndexEntry>), PersistError> {
        let made: usize = laid.values().map(Vec::len).sum();
        let mut entries = Vec::with_capacity(made + MORE);
        // Where among `changes` each searchable place was last written.
        let mut latest: PlaceMap<usize> =
            PlaceMap::with_capacity_and_hasher(changes.len(), BuildHasherDefault::default());
        for change in 0..changes.len() {
            // What a change replaces in the batch is an earlier change's,
            // read where it lies, never copied (2026-12-09).
            let (earlier, rest) = changes.split_at_mut(change);
            let Some((kind, key, value)) = rest.first_mut() else {
                break;
            };
            let kind: &'a str = kind;
            let Some(searched) = Searched::of(self.database, kind) else {
                continue;
            };
            let table = searched.table();
            let at = place(kind, key);
            let made = laid.remove(&*at);
            let last = latest.insert(at, change);
            let before: Option<Cow<'_, [u8]>> = match last {
                Some(last) => earlier[last].2.as_deref().map(Cow::Borrowed),
                None => match made {
                    Some(made) => {
                        entries.extend(made);
                        continue;
                    }
                    None => kept(kind, key)?.map(Cow::Owned),
                },
            };
            if let Some(before) = &before {
                let gone = searched.row(before, |row, id| self.entries(table, row, id))??;
                entries.extend(gone.into_iter().map(|key| (key, None)));
            }
            if let Some(bytes) = value {
                let (bytes, kept) =
                    searched.stamped(bytes, before.as_deref(), now, |row, id| {
                        self.entries(table, row, id).map(|keys| (keys, id))
                    })?;
                let (keys, id) = kept?;
                entries.extend(keys.into_iter().map(|key| (key, Some(id))));
                *value = Some(bytes);
            }
        }
        Ok((changes, entries))
    }

    /// The key of each entry of `table`'s indexes `row` belongs in: none
    /// for an index whose column it lacks, or whose flag it does not have.
    fn entries(&self, table: &str, row: &Row<'_>, id: u128) -> Result<Vec<Vec<u8>>, PersistError> {
        let table = self::table(self.database, table)
            .ok_or_else(|| super::record::malformed(format!("no table '{table}'")))?;
        let tag = id.to_be_bytes();
        let mut keys = Vec::with_capacity(table.indexes.len());
        for index in table.indexes {
            if let Some(flag) = index.only
                && value(row, flag) != Some(&Value::Flag(true))
            {
                continue;
            }
            // None made for an index whose column it lacks (2026-11-20).
            if index
                .columns
                .iter()
                .any(|column| value(row, column).is_none())
            {
                continue;
            }
            // Each key written once, in room for what it holds.
            let mut key = Vec::with_capacity(ENTRY);
            key.push(index.number);
            for value in index.columns.iter().filter_map(|column| value(row, column)) {
                encode(value, &mut key);
            }
            key.extend_from_slice(&tag);
            keys.push(key);
        }
        Ok(keys)
    }

    /// The records `index` of `table` finds whose first columns are
    /// `equal` and whose next, where `range` says, is from one time to
    /// another, both included: up to `most`, in the index's order or the
    /// reverse.
    ///
    /// # Errors
    ///
    /// Where the index is not one, or an entry fails its tag.
    pub(crate) fn find<E: Engine>(
        &self,
        store: &EncryptedStore<E>,
        at: (&str, &str),
        equal: &[Value<'_>],
        range: Option<(u64, u64)>,
        (most, reverse): (u32, bool),
    ) -> Result<Vec<u128>, PersistError> {
        let (_, Some((first, last))) = self.range(at, equal, range)? else {
            return Ok(Vec::new());
        };
        let most = usize::try_from(most).unwrap_or(usize::MAX);
        store.scan_index(&first, &last, most, reverse)
    }

    /// `index` of `table`, and the start of the keys of its entries whose
    /// first columns are `equal`.
    fn prefix(
        &self,
        (table, index): (&str, &str),
        equal: &[Value<'_>],
    ) -> Result<(&'static Index, Vec<u8>), PersistError> {
        let missing = || super::record::malformed(format!("no index {table}.{index}"));
        let table = self::table(self.database, table).ok_or_else(missing)?;
        let index: &Index = table
            .indexes
            .iter()
            .find(|candidate| candidate.name == index)
            .ok_or_else(missing)?;
        let mut prefix = Vec::with_capacity(ENTRY);
        prefix.push(index.number);
        for value in equal.iter().take(index.columns.len()) {
            encode(value, &mut prefix);
        }
        Ok((index, prefix))
    }

    /// `index` of `table`, and the first and last keys of the range its
    /// entries whose first columns are `equal` — and whose next, where
    /// `range` says, is from one value to another, both included — are
    /// kept in; no range where it holds none.
    fn range(
        &self,
        at: (&str, &str),
        equal: &[Value<'_>],
        range: Option<(u64, u64)>,
    ) -> Result<(&'static Index, Option<Range>), PersistError> {
        let (index, prefix) = self.prefix(at, equal)?;
        // The first key is the prefix itself, gone on from in the room it
        // was made in; only the last is made anew.
        let keys = match range {
            Some((from, to)) if from > to => None,
            Some((from, to)) => {
                let last = [prefix.as_slice(), &to.to_be_bytes(), &[0xFF; 17]].concat();
                let mut first = prefix;
                first.extend_from_slice(&from.to_be_bytes());
                Some((first, last))
            }
            None => {
                let last = [prefix.as_slice(), &[0xFF; 64]].concat();
                Some((prefix, last))
            }
        };
        Ok((index, keys))
    }
}

/// The first and last keys of a range of an index's entries, both included.
type Range = (Vec<u8>, Vec<u8>);

/// The room an entry's key is made in: its index's number, an identifier
/// and a time or two, and its record's identifier, without growing.
const ENTRY: usize = 64;

/// The room a batch's index entries are made with beyond those it laid out
/// as it made them: a record taken out or written over, laid out after,
/// takes a few (`Columns::written_over`).
const MORE: usize = 8;

/// `value` written after `key`, as an entry's key keeps it, in the clear:
/// an identifier as its sixteen bytes, words as their length and their
/// UTF-8, bytes as their length and themselves, and a time, a count or a
/// flag big-endian, so it sorts.
fn encode(value: &Value<'_>, key: &mut Vec<u8>) {
    match value {
        Value::Time(time) | Value::Count(time) => key.extend_from_slice(&time.to_be_bytes()),
        Value::Flag(flag) => key.push(u8::from(*flag)),
        Value::Text(text) => counted(text.as_bytes(), key),
        Value::Bytes(bytes) => counted(bytes, key),
        Value::Id(id) => key.extend_from_slice(&id.to_be_bytes()),
    }
}

/// `bytes` written after `key` after their length, so what follows them
/// sorts after them.
fn counted(bytes: &[u8], key: &mut Vec<u8>) {
    key.how_many(bytes.len()).bytes(bytes);
}

/// The value `row` holds in `column`, where it holds one.
fn value<'r>(row: &'r Row<'r>, column: &str) -> Option<&'r Value<'r>> {
    row.iter()
        .find(|(name, _)| *name == column)
        .and_then(|(_, value)| value.as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture::Memory;
    use crate::storage::journey::XmipJourneyStandingRecord;
    use crate::storage::operator_state::tests::paused;
    use crate::storage::{
        Ask, AuditFacts, CrossingRecord, Dead, Embedded, Failed, Held, Hold, KeptAudit,
        MemberRecord, Publication, Query, Span, XmipDeadMessage, XmipJourneyFacts,
        XmipJourneyRecord, XmipKeptStream, XmipMessageFacts, XmipMessageRecord, XmipStorage,
    };
    use secret::KekName;
    use std::assert_matches;
    use std::sync::Arc;
    use std::time::Duration;
    use xcore::clock::Stepped;
    use xcore::{AuditId, Clock, XmipJourneyId, XmipMessageId};

    /// The columns a row of `record` names.
    fn named(record: &impl Columned) -> Vec<&'static str> {
        record.row().into_iter().map(|(column, _)| column).collect()
    }

    /// Each searchable table, with the columns the row of a record of it
    /// names.
    fn rows() -> Vec<(&'static str, Vec<&'static str>)> {
        let journey = XmipJourneyRecord {
            journey: XmipJourneyId::new(1),
            body: Vec::new(),
            facts: XmipJourneyFacts::default(),
        };
        let standing = XmipJourneyStandingRecord {
            journey: XmipJourneyId::new(1),
            entries: 1,
            state: "Active".to_string(),
            send_port: None,
            message: None,
            origin: None,
            open: false,
            group_delivery: None,
            group_open: false,
            updated_unix_nanos: 0,
        };
        let entry = crate::fixture::crowd::entry(XmipJourneyId::new(1), 1, b"");
        let message = XmipMessageRecord {
            message: XmipMessageId::new(2),
            body: Vec::new(),
            facts: XmipMessageFacts::default(),
        };
        let held = Held {
            sequence: 0,
            hold: Hold {
                queue: 3,
                journey: XmipJourneyId::new(1),
                body: Vec::new(),
            },
            held_unix_nanos: 0,
            failed: false,
            due_unix_nanos: None,
        };
        let dead = Dead {
            sequence: 0,
            message: XmipDeadMessage::default(),
        };
        let failed = Failed {
            queue: 3,
            sequence: 0,
            journey: XmipJourneyId::new(1),
            place: 0,
            reason: "refused".to_string(),
            failed_unix_nanos: 0,
        };
        let audit = KeptAudit {
            id: AuditId::new(4),
            streams: Vec::new(),
            facts: AuditFacts::default(),
        };
        let kept_stream = XmipKeptStream {
            audit: AuditId::new(4),
            stream: crate::storage::XmipStreamRecord {
                stream: xcore::XmipStreamId::new(6),
                length: 0,
                chunks: 1,
                digest: [0; crate::storage::DIGEST],
                written_unix_nanos: 0,
            },
        };
        vec![
            ("journey", named(&journey)),
            ("journey_entry", named(&entry)),
            ("journey_standing", named(&standing)),
            ("message", named(&message)),
            ("held", named(&held)),
            ("dead_message", named(&dead)),
            ("failed_message", named(&failed)),
            ("audit", named(&audit)),
            ("audit_stream", named(&kept_stream)),
            ("scope_pause", named(&paused(5, "a node"))),
            ("membership", named(&member())),
            ("journey_hop", named(&hop())),
            ("crossing", named(&crossing())),
        ]
    }

    /// A Message sent: every column it may hold nothing in holding
    /// something.
    fn hop() -> crate::storage::HopRecord {
        crate::storage::Hop {
            step: crate::storage::Step::Sent,
            node: "a node".to_string(),
            definition: "BillingHttps".to_string(),
            port: "Billing".to_string(),
        }
        .record(2, Some(1))
    }

    /// What a node counted where it knew no far end: every column filled,
    /// the peer with no words.
    fn crossing() -> CrossingRecord {
        CrossingRecord {
            node: "a node".to_string(),
            direction: "inbound".to_string(),
            protocol: "file".to_string(),
            place: "/srv/xmip/in".to_string(),
            peer: String::new(),
            attempts: 3,
            refused: 1,
            first_unix_nanos: 1,
            last_unix_nanos: 2,
        }
    }

    /// A member stopped in order at a Storage node's place: every column
    /// it may hold nothing in holding something.
    fn member() -> MemberRecord {
        MemberRecord {
            process: 6,
            start: 5,
            node: "a node".to_string(),
            roles: "storage".to_string(),
            evidence: "declares storage; no Node capability".to_string(),
            operate: Some("127.0.0.1:7443".to_string()),
            sync: Some("127.0.0.1:7444".to_string()),
            storage_place: Some(0),
            save: "sha256:00".to_string(),
            serial: 1,
            started_unix_nanos: 1,
            stopped_unix_nanos: Some(2),
            written: 3,
            latest: true,
        }
    }

    #[test]
    fn every_searchable_column_is_filled_from_its_record_and_every_index_from_its_row() {
        for (name, names) in rows() {
            // The searchable one, where two databases have a table of the name.
            let tables = TABLES.iter().filter(|t| t.name == name);
            let table = tables.max_by_key(|t| t.indexes.len()).expect("a table");
            for column in table.columns {
                let kept = table.key.contains(&column.name)
                    || table.unique.contains(&column.name)
                    || column.name == "body";
                assert!(
                    kept || names.contains(&column.name),
                    "{name}.{}",
                    column.name
                );
            }
            for column in &names {
                assert!(
                    table.columns.iter().any(|c| c.name == *column),
                    "{name}.{column}"
                );
            }
            for index in table.indexes {
                for column in index.columns {
                    assert!(names.contains(column), "{}: {column}", index.name);
                }
            }
        }
    }

    #[test]
    fn each_index_has_a_number_of_its_own_and_a_partial_one_filters_on_a_flag() {
        let mut numbers: Vec<u8> = TABLES
            .iter()
            .flat_map(|table| table.indexes.iter().map(|index| index.number))
            .collect();
        let count = numbers.len();
        numbers.sort_unstable();
        numbers.dedup();
        assert_eq!(numbers.len(), count);
        for table in TABLES {
            for index in table.indexes {
                if let Some(flag) = index.only {
                    let column = table.columns.iter().find(|c| c.name == flag);
                    let kind = column.expect("its flag").kind;
                    assert_eq!(kind, super::super::schema::Kind::Flag, "{}", index.name);
                }
            }
        }
    }

    /// A node at the epoch, and the clock it is stepped by: its time is the
    /// nanoseconds passed since.
    fn node() -> (Embedded<Memory, Memory>, Arc<Stepped>) {
        let keys = secret::Held::new(secret::fixture::Memory::default());
        let kek = KekName::new("storage").expect("name");
        let clock = Arc::new(Stepped::default());
        let node = Embedded::over(
            EncryptedStore::open(Memory::default(), &keys, &kek).expect("runtime"),
            EncryptedStore::open(Memory::default(), &keys, &kek).expect("administration"),
            EncryptedStore::open(Memory::default(), &keys, &kek).expect("audit"),
            Arc::clone(&clock) as Arc<dyn Clock>,
        )
        .expect("node");
        (node, clock)
    }

    fn find(node: &dyn XmipStorage, ask: Ask) -> Vec<u128> {
        let query = Query {
            ask,
            most: 10,
            newest_first: false,
        };
        node.query(&query).expect("asked")
    }

    fn span(from: u64, to: u64) -> Span {
        Span {
            from_unix_nanos: from,
            to_unix_nanos: to,
        }
    }

    /// The Xmip Journey `id + 100` of the Xmip Message `id`, bound for `port`.
    fn journey(id: u128, port: &str) -> XmipJourneyRecord {
        XmipJourneyRecord {
            journey: XmipJourneyId::new(id + 100),
            body: b"to send".to_vec(),
            facts: XmipJourneyFacts {
                send_port: Some(port.to_string()),
                previous_journey: Some(8),
                message: Some(id),
                ..XmipJourneyFacts::default()
            },
        }
    }

    /// The first entry of the Xmip Journey `id + 100` written, which leaves it
    /// Completed.
    fn completed(node: &Embedded<Memory, Memory>, id: u128) {
        let journey = XmipJourneyId::new(id + 100);
        let claim = node.claim(journey, "a node", id, Duration::from_secs(30));
        let claim = claim.expect("asked").expect("claimed");
        let mut hand_on = crate::fixture::crowd::hand_on(claim);
        hand_on.result.facts.state = "Completed".to_string();
        hand_on.result.facts.message = Some(id);
        assert!(node.hand_on(hand_on).expect("handed on").0);
    }

    /// The Message `id` from `party`, with its Journey ([`journey`]), held in
    /// the queue nine, and its audit record `id + 200`, a failure for the
    /// Message two.
    fn published(id: u128, party: &str, port: &str) -> Publication {
        Publication {
            message: XmipMessageRecord {
                message: XmipMessageId::new(id),
                body: b"order".to_vec(),
                facts: XmipMessageFacts {
                    party: Some(party.to_string()),
                    contract: Some("Order".to_string()),
                    previous_message: Some(7),
                    ..XmipMessageFacts::default()
                },
            },
            journeys: vec![journey(id, port)],
            held: vec![Hold {
                queue: 9,
                journey: XmipJourneyId::new(id + 100),
                body: Vec::new(),
            }],
            dead: None,
            audit: crate::storage::AuditEntry {
                id: AuditId::new(id + 200),
                body: b"published".to_vec(),
                audited: None,
                facts: AuditFacts {
                    occurred_unix_nanos: 50,
                    failed: id == 2,
                    artifact_name: Some("OrdersIn".to_string()),
                    journey: Some(id + 100),
                    message: Some(id),
                    ..AuditFacts::default()
                },
            },
            claims: Vec::new(),
            lease_nanos: 0,
            hop: None,
        }
    }

    /// Three Publications: partner-x's to Billing at ten, partner-x's to
    /// Archive and Fabrikam's to Billing, in another state, at twenty.
    fn three() -> (Embedded<Memory, Memory>, Arc<Stepped>) {
        let (node, clock) = node();
        clock.pass(Duration::from_nanos(10));
        node.publish(published(1, "partner-x", "Billing"))
            .expect("published");
        clock.pass(Duration::from_nanos(10));
        node.publish(published(2, "partner-x", "Archive"))
            .expect("published");
        node.publish(published(3, "Fabrikam", "Billing"))
            .expect("published");
        completed(&node, 3);
        (node, clock)
    }

    #[test]
    fn messages_are_found_by_party_contract_time_and_what_they_came_from() {
        let (node, _) = three();
        let party = |created| Ask::MessagesFromParty {
            party: "partner-x".to_string(),
            created,
        };
        assert_eq!(find(&node, party(Span::ALL)), [1, 2], "oldest first");
        assert_eq!(find(&node, party(span(15, 25))), [2]);
        let contract = Ask::MessagesOfContract {
            contract: "Order".to_string(),
            created: Span::ALL,
        };
        assert_eq!(find(&node, contract).len(), 3);
        let first = Ask::MessagesCreated {
            created: span(0, 10),
        };
        assert_eq!(find(&node, first), [1]);
        assert_eq!(find(&node, Ask::MessagesAfter { message: 7 }).len(), 3);
        let newest = Query {
            ask: party(Span::ALL),
            most: 1,
            newest_first: true,
        };
        assert_eq!(node.query(&newest).expect("asked"), [2], "newest, one");
    }

    #[test]
    fn messages_are_found_by_send_port_and_state_and_an_entry_moves_them() {
        let (node, clock) = three();
        let billing = |state: &str| Ask::MessagesAtSendPort {
            send_port: "Billing".to_string(),
            state: state.to_string(),
        };
        assert_eq!(find(&node, billing("Active")), [101]);
        assert_eq!(find(&node, billing("Completed")), [103]);
        let waiting = Ask::MessagesInState {
            state: "Active".to_string(),
            updated: Span::ALL,
        };
        assert_eq!(find(&node, waiting.clone()), [101, 102], "by when written");
        assert_eq!(find(&node, Ask::JourneysAfter { journey: 8 }).len(), 3);
        assert_eq!(find(&node, Ask::JourneysHolding { message: 2 }), [102]);
        let held = Ask::Held {
            queue: 9,
            held: span(20, 20),
        };
        assert_eq!(find(&node, held).len(), 2);
        let crossed = Ask::MessagesAtSendPort {
            send_port: "partner-x".to_string(),
            state: "Active".to_string(),
        };
        assert_eq!(find(&node, crossed), [], "a Party is no Send Port");

        clock.pass(Duration::from_nanos(10));
        completed(&node, 1);
        assert_eq!(find(&node, waiting), [102], "its old entries gone");
        let mut moved = find(&node, billing("Completed"));
        moved.sort_unstable();
        assert_eq!(moved, [101, 103]);
        let facts = node.read_journey(XmipJourneyId::new(101)).expect("read");
        assert_eq!(facts.expect("there").facts.created_unix_nanos, 10);
        let entry = node.read_journey_entry(XmipJourneyId::new(101), 1);
        let entry = entry.expect("read").expect("there");
        assert_eq!(entry.facts.written_unix_nanos, 30, "each its own time");
    }

    /// Every index entry `store` keeps, its key after the index mark and the
    /// record it finds, in their order.
    fn indexed(store: &EncryptedStore<Memory>) -> Vec<(Vec<u8>, u128)> {
        let entries = store.scan_index_keyed(&[], &[0xFF; 80], usize::MAX, false);
        entries.expect("read")
    }

    /// `first` of `kind` written, then each of `changes` made to it and
    /// written over it twice: as a whole rewrite, the record it replaces
    /// read and decoded; and laid out once over it ([`Columns::laid`]).
    /// Both leave the same record and the same index entries, and the
    /// second writes only the entries the two differ in.
    fn laid_once_as_rewritten<T: Columned + Clone>(
        kind: &'static str,
        first: &T,
        changes: &[fn(&mut T)],
    ) {
        let keys = secret::Held::new(secret::fixture::Memory::default());
        let kek = KekName::new("storage").expect("name");
        let columns = Columns::of(Database::Runtime);
        let key = first.id().to_be_bytes().to_vec();
        for change in changes {
            let open = || EncryptedStore::open(Memory::default(), &keys, &kek).expect("open");
            let (whole, once) = (open(), open());
            for store in [&whole, &once] {
                let made = vec![(kind, key.clone(), Some(first.bytes()))];
                let (written, entries) = columns.written(store, made, 10).expect("laid");
                store.apply_indexed(&written, &entries).expect("written");
            }
            let mut after = first.clone();
            change(&mut after);
            let rewrite = vec![(kind, key.clone(), Some(after.bytes()))];
            let (written, rewritten) = columns.written(&whole, rewrite, 20).expect("laid");
            whole.apply_indexed(&written, &rewritten).expect("written");
            let before = once.get(kind, &key).expect("read").expect("there");
            let before = T::from_bytes(&before).expect("a record");
            let (bytes, entries) = columns
                .laid(kind, &mut after, Some(&before), 20)
                .expect("laid");
            let written = [(kind, key.clone(), Some(bytes))];
            once.apply_indexed(&written, &entries).expect("written");
            let read = |store: &EncryptedStore<Memory>| store.get(kind, &key).expect("read");
            assert_eq!(read(&once), read(&whole), "{kind}: the same record");
            assert_eq!(indexed(&once), indexed(&whole), "{kind}: the same entries");
            assert!(
                entries.len() < rewritten.len(),
                "{kind}: {} entries written where a rewrite writes {}",
                entries.len(),
                rewritten.len()
            );
        }
    }

    #[test]
    fn a_record_laid_out_once_over_the_one_it_replaces_leaves_what_a_whole_rewrite_leaves() {
        let first = XmipJourneyStandingRecord {
            journey: XmipJourneyId::new(101),
            entries: 0,
            state: "Active".to_string(),
            send_port: Some("Billing".to_string()),
            message: Some(1),
            origin: None,
            open: false,
            group_delivery: None,
            group_open: false,
            updated_unix_nanos: 0,
        };
        laid_once_as_rewritten(
            super::super::commit::JOURNEY_STANDING,
            &first,
            &[
                |after| after.state = "Completed".to_string(),
                |after| after.send_port = Some("Archive".to_string()),
                |after| after.message = None,
                |after| {
                    after.origin = Some(9);
                    after.open = true;
                },
                |after| after.entries = 1,
            ],
        );
        let held = Held {
            sequence: 4,
            hold: Hold {
                queue: 9,
                journey: XmipJourneyId::new(101),
                body: b"facts".to_vec(),
            },
            held_unix_nanos: 0,
            failed: false,
            due_unix_nanos: None,
        };
        laid_once_as_rewritten(
            super::super::commit::HELD,
            &held,
            &[
                |after| after.due_unix_nanos = Some(5_000),
                |after| after.failed = true,
            ],
        );
    }

    #[test]
    fn audit_records_are_found_once_the_keeper_kept_them() {
        let (node, _) = three();
        let of_journey = Ask::AuditOfJourney { journey: 101 };
        assert_eq!(find(&node, of_journey.clone()), [], "not kept yet");
        assert_eq!(node.keep_audit(10, 4096).expect("kept"), 3);
        assert_eq!(find(&node, of_journey), [201]);
        assert_eq!(find(&node, Ask::AuditOfMessage { message: 3 }), [203]);
        let failed = Ask::AuditFailed {
            occurred: Span::ALL,
        };
        assert_eq!(find(&node, failed), [202], "only a failure");
        let artifact = Ask::AuditOfArtifact {
            artifact: "OrdersIn".to_string(),
            occurred: span(50, 50),
        };
        assert_eq!(find(&node, artifact).len(), 3);
        let before = Ask::AuditOccurred {
            occurred: span(0, 49),
        };
        assert_eq!(find(&node, before), []);
    }

    #[test]
    fn dead_messages_are_found_by_time() {
        let (node, _) = node();
        let mut unmatched = published(4, "partner-x", "Billing");
        unmatched.journeys.clear();
        unmatched.held.clear();
        unmatched.dead = Some(XmipDeadMessage {
            queue: 11,
            message: XmipMessageId::new(4),
            received_unix_nanos: 40,
            node: "a node".to_string(),
            location: "OrdersIn".to_string(),
            ..XmipDeadMessage::default()
        });
        node.publish(unmatched).expect("published");
        let dead = |queued| Ask::DeadMessages { queue: 11, queued };
        assert_eq!(find(&node, dead(span(40, 40))), [4]);
        assert_eq!(find(&node, dead(span(41, 99))), []);
    }

    #[test]
    fn a_publication_whose_write_fails_leaves_no_entry() {
        use super::super::commit::PLACES;
        use super::super::queue::places_key;
        let (node, _) = node();
        node.runtime()
            .put(PLACES, &places_key(9), b"torn")
            .expect("torn");
        assert_matches!(node.publish(published(1, "partner-x", "Billing")), Err(_));
        let party = Ask::MessagesFromParty {
            party: "partner-x".to_string(),
            created: Span::ALL,
        };
        assert_eq!(find(&node, party), []);
        assert_eq!(find(&node, Ask::JourneysAfter { journey: 8 }), []);
    }
}
