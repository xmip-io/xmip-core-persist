//! A Xmip Journey as Xmip Storage keeps it: written once, when the Xmip
//! Subscription that matched made it, and each entry of it written once, when
//! it happened, under its number. Neither is ever written over (the owner,
//! 2026-12-31): what could have been changed proves nothing.
//!
//! **Where it stands is a lookup, not evidence.** A search asks which Xmip
//! Messages are Failed, and a step asks which entry is the last. Both are
//! answered by one record per Xmip Journey ([`XmipJourneyStandingRecord`]),
//! made here from the entries as each is written, in the same write. It is
//! the one of the three that changes, no writer sends it, and it can be made
//! again from the other two.

use codec::cursor::Cursor;
use codec::form::Form;
use codec::writer::ByteWriter;
use xcore::XmipJourneyId;

use super::claimed::{read_optional, write_optional};
use super::commit::{Batch, JOURNEY, JOURNEY_ENTRY, JOURNEY_STANDING};
use super::facts::{read_id_maybe, read_text_maybe, write_id_maybe, write_text_maybe};
use super::hold::Hold;
use super::origin;
use super::record::{XmipJourneyEntryRecord, XmipJourneyRecord, malformed};
use crate::{EncryptedStore, Engine, PersistError};

/// A Xmip Journey as it was made, and its last entry, where it has one: what
/// a step takes it up by.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XmipKeptJourney {
    pub journey: XmipJourneyRecord,
    pub last: Option<XmipJourneyEntryRecord>,
}

impl XmipKeptJourney {
    /// The Xmip Message it stands at: its last entry's, or the one it was
    /// opened over.
    #[must_use]
    pub fn message(&self) -> Option<u128> {
        self.last
            .as_ref()
            .map_or(self.journey.facts.message, |last| last.facts.message)
    }
}

/// Where a Xmip Journey stands: how many entries it has, and what the last of
/// them says that a search asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct XmipJourneyStandingRecord {
    pub(crate) journey: XmipJourneyId,
    pub(crate) entries: u32,
    pub(crate) state: String,
    pub(crate) send_port: Option<String>,
    pub(crate) message: Option<u128>,
    /// The Xmip Message its Xmip Stream was received as and the Send Port
    /// Group delivery it is a member of, where either holds a place in a
    /// sequence, and whether it still keeps each there (`super::origin`).
    pub(crate) origin: Option<u128>,
    pub(crate) open: bool,
    pub(crate) group_delivery: Option<u128>,
    pub(crate) group_open: bool,
    /// When Xmip Storage last wrote an entry of it, or it.
    pub(crate) updated_unix_nanos: u64,
}

impl XmipJourneyStandingRecord {
    /// `journey` as it is opened: Active, keeping every place it was opened
    /// with.
    fn opened(journey: &XmipJourneyRecord) -> Self {
        let facts = &journey.facts;
        Self {
            journey: journey.journey,
            entries: 0,
            state: "Active".to_string(),
            send_port: facts.send_port.clone(),
            message: facts.message,
            origin: facts.origin,
            open: facts.origin.is_some(),
            group_delivery: facts.group_delivery,
            group_open: facts.group_delivery.is_some(),
            updated_unix_nanos: 0,
        }
    }

    /// Where it stands once `entry` is written after what it had.
    fn entered(&self, entry: &XmipJourneyEntryRecord) -> Self {
        let facts = &entry.facts;
        Self {
            journey: self.journey,
            entries: entry.number,
            state: facts.state.clone(),
            send_port: self.send_port.clone(),
            message: facts.message,
            origin: self.origin,
            open: self.origin.is_some() && facts.open,
            group_delivery: self.group_delivery,
            group_open: self.group_delivery.is_some() && facts.group_open,
            updated_unix_nanos: 0,
        }
    }
}

impl Form for XmipJourneyStandingRecord {
    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.journey.value()).u32_be(self.entries);
        codec::field::text(out, &self.state);
        write_text_maybe(out, self.send_port.as_deref());
        write_id_maybe(out, self.message);
        write_id_maybe(out, self.origin);
        out.byte(u8::from(self.open));
        write_id_maybe(out, self.group_delivery);
        out.byte(u8::from(self.group_open));
        out.u64_be(self.updated_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            journey: XmipJourneyId::new(cursor.u128_be()?),
            entries: cursor.u32_be()?,
            state: codec::field::read_text(cursor)?,
            send_port: read_text_maybe(cursor)?,
            message: read_id_maybe(cursor)?,
            origin: read_id_maybe(cursor)?,
            open: cursor.byte()? != 0,
            group_delivery: read_id_maybe(cursor)?,
            group_open: cursor.byte()? != 0,
            updated_unix_nanos: cursor.u64_be()?,
        })
    }
}

impl Form for XmipKeptJourney {
    fn write(&self, out: &mut Vec<u8>) {
        self.journey.write(out);
        write_optional(out, self.last.as_ref());
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            journey: XmipJourneyRecord::read(cursor)?,
            last: read_optional(cursor)?,
        })
    }
}

/// Where the entry `number` of `journey` is kept: in their order.
pub(crate) fn entry_key(journey: XmipJourneyId, number: u32) -> Vec<u8> {
    [
        journey.value().to_be_bytes().as_slice(),
        &number.to_be_bytes(),
    ]
    .concat()
}

/// `journey` made, written in `batch`: once. The same asked again writes
/// nothing; another under its identifier is refused. `places` are those the
/// write that opens it takes (`super::origin::counted`).
///
/// # Errors
///
/// Where one was written before that is not this one, or a record cannot be
/// read.
pub(crate) fn open<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &mut Batch<'_>,
    journey: XmipJourneyRecord,
    places: &[Hold],
) -> Result<(), PersistError> {
    let key = journey.journey.value().to_be_bytes();
    if let Some(bytes) = batch.read(store, JOURNEY, &key)? {
        if XmipJourneyRecord::from_bytes(&bytes)?.body == journey.body {
            return Ok(());
        }
        return Err(malformed(format!(
            "the Xmip Journey {} is written, and is never written over",
            journey.journey
        )));
    }
    let standing = XmipJourneyStandingRecord::opened(&journey);
    origin::counted(store, batch, (None, &standing), places)?;
    batch.created(JOURNEY_STANDING, key.to_vec(), standing)?;
    batch.created(JOURNEY, key.to_vec(), journey)
}

/// `entry` written in `batch` after every entry its Xmip Journey has: once,
/// under the next number. `places` are those its hand-on takes.
///
/// # Errors
///
/// Where its Xmip Journey is not written, its number is not the next — an
/// entry is there already, or one before it is missing — or a record cannot
/// be read.
pub(crate) fn enter<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &mut Batch<'_>,
    entry: XmipJourneyEntryRecord,
    places: &[Hold],
) -> Result<(), PersistError> {
    let key = entry.journey.value().to_be_bytes();
    let Some(before) = batch.read(store, JOURNEY_STANDING, &key)? else {
        return Err(malformed(format!(
            "an entry of the Xmip Journey {}, which is not written",
            entry.journey
        )));
    };
    let before = XmipJourneyStandingRecord::from_bytes(&before)?;
    if before.entries.checked_add(1) != Some(entry.number) {
        return Err(malformed(format!(
            "the Xmip Journey {} has {} entries, and none is written over: entry {} is not \
             its next",
            entry.journey, before.entries, entry.number
        )));
    }
    let standing = before.entered(&entry);
    origin::counted(store, batch, (Some(&before), &standing), places)?;
    batch.replaced(JOURNEY_STANDING, key.to_vec(), standing, Some(&before))?;
    batch.created(JOURNEY_ENTRY, entry_key(entry.journey, entry.number), entry)
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;
    use crate::fixture::crowd::{LEASE, entry, hand_on, node, publication};
    use crate::storage::{Ask, Query, Span, XmipStorage};

    fn handed(node: &crate::fixture::crowd::Node, token: u128, entry: XmipJourneyEntryRecord) {
        let claim = node.claim(entry.journey, "a node", token, LEASE);
        let mut hand_on = hand_on(claim.expect("asked").expect("claimed"));
        hand_on.result = entry;
        assert!(node.hand_on(hand_on).expect("handed on").0);
    }

    #[test]
    fn a_journey_and_every_entry_of_it_stay_as_they_were_written() {
        let (node, _) = node();
        let id = XmipJourneyId::new(1);
        node.publish(publication(1..2)).expect("published");
        let made = node.read_journey(id).expect("read").expect("written");
        handed(&node, 1, entry(id, 1, b"tried"));
        let first = node.read_journey_entry(id, 1).expect("read");
        assert_eq!(first.as_ref().expect("written").body, b"tried");
        handed(&node, 2, entry(id, 2, b"sent"));

        assert_eq!(node.read_journey(id).expect("read"), Some(made.clone()));
        assert_eq!(node.read_journey_entry(id, 1).expect("read"), first);
        assert_eq!(node.read_journey_entry(id, 3).expect("read"), None);
        let kept = node.read_journey_standing(id).expect("read").expect("kept");
        assert_eq!(kept.journey, made);
        assert_eq!(kept.last.expect("an entry").body, b"sent");
    }

    #[test]
    fn neither_is_written_over() {
        let (node, _) = node();
        let id = XmipJourneyId::new(1);
        node.publish(publication(1..2)).expect("published");
        let made = node.read_journey(id).expect("read").expect("written");
        node.write_journey(&made).expect("the same, asked again");
        let mut other = made.clone();
        other.body = b"changed".to_vec();
        assert_matches!(node.write_journey(&other), Err(_));
        assert_eq!(node.read_journey(id).expect("read"), Some(made));

        handed(&node, 1, entry(id, 1, b"tried"));
        for number in [0, 1, 3] {
            let claim = node.claim(id, "a node", 10 + u128::from(number), LEASE);
            let claim = claim.expect("asked").expect("claimed");
            let mut again = hand_on(claim.clone());
            again.result = entry(id, number, b"changed");
            assert_matches!(node.hand_on(again), Err(_), "entry {number}");
            node.release(&claim).expect("given back");
        }
        let first = node.read_journey_entry(id, 1).expect("read");
        assert_eq!(first.expect("written").body, b"tried");
    }

    #[test]
    fn an_entry_of_a_journey_never_written_is_refused() {
        let (node, _) = node();
        let id = XmipJourneyId::new(9);
        let claim = node.claim(id, "a node", 1, LEASE).expect("asked");
        assert_matches!(node.hand_on(hand_on(claim.expect("claimed"))), Err(_));
        assert_eq!(node.read_journey_standing(id).expect("read"), None);
    }

    #[test]
    fn a_search_finds_a_journey_where_its_last_entry_says_it_stands() {
        let (node, _) = node();
        let id = XmipJourneyId::new(1);
        node.publish(publication(1..2)).expect("published");
        let found = |state: &str| {
            let ask = Ask::MessagesInState {
                state: state.to_string(),
                updated: Span::ALL,
            };
            let query = Query {
                ask,
                most: 9,
                newest_first: false,
            };
            node.query(&query).expect("asked")
        };
        assert_eq!((found("Active"), found("Failed")), (vec![1], vec![]));
        let mut failed = entry(id, 1, b"refused");
        failed.facts.state = "Failed".to_string();
        handed(&node, 1, failed);
        assert_eq!((found("Active"), found("Failed")), (vec![], vec![1]));
    }

    #[test]
    fn where_it_stands_comes_back_from_its_bytes_as_it_was() {
        let standing = XmipJourneyStandingRecord {
            journey: XmipJourneyId::new(1),
            entries: 2,
            state: "Failed".to_string(),
            send_port: Some("Billing".to_string()),
            message: Some(3),
            origin: Some(4),
            open: true,
            group_delivery: Some(5),
            group_open: true,
            updated_unix_nanos: 6,
        };
        let read = XmipJourneyStandingRecord::from_bytes(&standing.bytes());
        assert_eq!(read.expect("read"), standing);
    }
}
