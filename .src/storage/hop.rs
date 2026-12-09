//! Where a Message went: one hop for each step that handled it — received
//! at a Receive Location, work-processed by a Work Process, sent through a
//! Send Location of a Send Port, the one that took it after any failover —
//! with the node that took the step, as Xmip Storage keeps it in a
//! table of its own, the Journey Hop table of the runtime database
//! (`runtime-model.md` section 22; ADR-0066, amendment 2026-12-09; open
//! problem 445). The owner, 2026-12-08, of an Instance's count of turns:
//! *jumps between processes or nodes is instructive. The number presented
//! now is uninformative*.
//!
//! **Written with the step's own write**, never in one of its own: a
//! received hop in the Publication of the Message received, a
//! work-processed hop in a Work Process's turn and a sent hop in a send's
//! hand-on, each asked by the step ([`Hop`]) and laid out by Xmip Storage,
//! which sets when on its own clock. A step taken again — a send retried,
//! a turn after a Retry — writes the same hop again, at its new time.
//!
//! **Found by its Message**, oldest first (`journey_hop_message`;
//! [`super::Ask::HopsOf`]): every step a Message took, so an Instance's
//! path is the hops of the Messages it handled. **And by where**
//! (`journey_hop_definition`; [`super::Ask::HopsAt`]): the Messages a
//! Receive Location received or a Send Location sent, newest first, which
//! are their Instances.

use codec::CodecError;
use codec::cursor::Cursor;
use codec::field;
use codec::form::Form;
use codec::writer::ByteWriter;

use super::commit::Batch;
use super::row::{Columned, Row, Value};
use crate::{EncryptedStore, Engine, PersistError};

/// Where the Journey Hop table keeps a hop, by its identifier.
pub(crate) const HOP: &str = "journey-hop";

/// Which step a hop is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Step {
    /// Received at a Receive Location and published.
    Received,
    /// Taken by a Work Process's turn.
    WorkProcessed,
    /// Sent by a Send Port, or tried.
    Sent,
}

impl Step {
    /// Every step, in the order a Message takes them.
    pub const ALL: [Self; 3] = [Self::Received, Self::WorkProcessed, Self::Sent];

    /// How a column and a surface say it.
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Received => "received",
            Self::WorkProcessed => "work-processed",
            Self::Sent => "sent",
        }
    }

    /// The step `word` says, where it says one.
    #[must_use]
    pub fn named(word: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|step| step.word() == word)
    }

    const fn number(self) -> u8 {
        match self {
            Self::Received => 1,
            Self::WorkProcessed => 2,
            Self::Sent => 3,
        }
    }
}

/// A hop as a step asks it written: which step, the node that took it, by
/// its scope, and the Definition it ran — the Receive Location, the Work
/// Process or the Send Location, by its configured name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hop {
    pub step: Step,
    pub node: String,
    pub definition: String,
    /// The Port of the Location `definition` names: for a received hop,
    /// the Receive Location's Receive Port; for a sent hop, the Send Port
    /// whose Send Location sent it; empty for any other.
    pub port: String,
}

/// A hop as Xmip Storage keeps it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HopRecord {
    /// Its identifier: named from its Message or Journey and its step
    /// ([`hop_id`]), so a step taken again writes the same hop.
    pub hop: u128,
    /// The Message the step handled.
    pub message: u128,
    /// The Journey it handled it on; none for a Message received, whose
    /// Journeys its Publication opens.
    pub journey: Option<u128>,
    pub step: Step,
    pub node: String,
    pub definition: String,
    /// Its Location's Port: a received hop's Receive Port, a sent hop's
    /// Send Port; empty for any other.
    pub port: String,
    /// When Xmip Storage wrote it, on its own clock.
    pub at_unix_nanos: u64,
}

/// The identifier of the hop `step` of `subject` — the Message received,
/// or the Journey a turn or a send took — named from both, the same on
/// every node.
#[must_use]
pub fn hop_id(subject: u128, step: Step) -> u128 {
    super::hold::named(&format!("journey-hop/{}/{subject:032x}", step.word()))
}

impl Hop {
    /// The record it is, of `message` on `journey`, its identifier named
    /// from the Journey where there is one, else from the Message.
    #[must_use]
    pub fn record(&self, message: u128, journey: Option<u128>) -> HopRecord {
        HopRecord {
            hop: hop_id(journey.unwrap_or(message), self.step),
            message,
            journey,
            step: self.step,
            node: self.node.clone(),
            definition: self.definition.clone(),
            port: self.port.clone(),
            at_unix_nanos: 0,
        }
    }
}

impl Form for Step {
    fn write(&self, out: &mut Vec<u8>) {
        out.byte(self.number());
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        let number = cursor.byte()?;
        Self::ALL
            .into_iter()
            .find(|step| step.number() == number)
            .ok_or_else(|| CodecError::new(format!("no step is numbered {number}")))
    }
}

impl Form for Hop {
    fn write(&self, out: &mut Vec<u8>) {
        self.step.write(out);
        field::text(out, &self.node);
        field::text(out, &self.definition);
        field::text(out, &self.port);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            step: Step::read(cursor)?,
            node: field::read_text(cursor)?,
            definition: field::read_text(cursor)?,
            port: field::read_text(cursor)?,
        })
    }
}

impl Form for HopRecord {
    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.hop);
        out.u128_be(self.message);
        out.byte(u8::from(self.journey.is_some()));
        out.u128_be(self.journey.unwrap_or(0));
        self.step.write(out);
        field::text(out, &self.node);
        field::text(out, &self.definition);
        field::text(out, &self.port);
        out.u64_be(self.at_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        let hop = cursor.u128_be()?;
        let message = cursor.u128_be()?;
        let has = cursor.byte()? != 0;
        let journey = cursor.u128_be()?;
        Ok(Self {
            hop,
            message,
            journey: has.then_some(journey),
            step: Step::read(cursor)?,
            node: field::read_text(cursor)?,
            definition: field::read_text(cursor)?,
            port: field::read_text(cursor)?,
            at_unix_nanos: cursor.u64_be()?,
        })
    }
}

impl Columned for HopRecord {
    fn id(&self) -> u128 {
        self.hop
    }

    fn stamp(&mut self, now: u64, _: Option<&Self>) {
        self.at_unix_nanos = now;
    }

    fn row(&self) -> Row {
        vec![
            ("message", Some(Value::Id(self.message))),
            ("journey", self.journey.map(Value::Id)),
            ("step", Some(Value::Text(self.step.word().to_string()))),
            ("node", Some(Value::Text(self.node.clone()))),
            ("definition", Some(Value::Text(self.definition.clone()))),
            (
                "port",
                (!self.port.is_empty()).then(|| Value::Text(self.port.clone())),
            ),
            ("at", Some(Value::Time(self.at_unix_nanos))),
        ]
    }
}

/// `hop` of `message` on `journey`, where a step asked one, written in
/// `batch`.
pub(crate) fn write(
    batch: &mut Batch<'_>,
    hop: Option<&Hop>,
    message: u128,
    journey: Option<u128>,
) {
    if let Some(hop) = hop {
        let record = hop.record(message, journey);
        batch.record(HOP, record.hop, &record);
    }
}

/// The hop `hop`, where the Ledger keeps one.
pub(crate) fn read_hop<R: Engine>(
    store: &EncryptedStore<R>,
    hop: u128,
) -> Result<Option<HopRecord>, PersistError> {
    store
        .get(HOP, &hop.to_be_bytes())?
        .map(|bytes| HopRecord::from_bytes(&bytes))
        .transpose()
        .map_err(PersistError::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hop_comes_back_from_its_bytes_named_by_its_journey_or_its_message() {
        let hop = Hop {
            step: Step::Sent,
            node: configure::fixture::test_cluster().node_scope(0),
            definition: "BillingHttps".to_string(),
            port: "Billing".to_string(),
        };
        let sent = hop.record(7, Some(9));
        assert_eq!(sent.hop, hop_id(9, Step::Sent), "named by its Journey");
        assert_eq!(HopRecord::from_bytes(&sent.bytes()).expect("read"), sent);
        let received = Hop {
            step: Step::Received,
            definition: "OrdersIn".to_string(),
            port: String::new(),
            ..hop.clone()
        }
        .record(7, None);
        assert_eq!(received.hop, hop_id(7, Step::Received), "by its Message");
        assert_ne!(received.hop, hop_id(7, Step::Sent));
        assert_eq!(
            HopRecord::from_bytes(&received.bytes()).expect("read"),
            received
        );
        assert_eq!(Hop::from_bytes(&hop.bytes()).expect("read"), hop);
        assert_eq!(Step::named("work-processed"), Some(Step::WorkProcessed));
        assert_eq!(Step::named("turned"), None);
    }
}
