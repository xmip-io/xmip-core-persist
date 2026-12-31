//! One write the embedded Storage node's writer decides, and what it
//! decided (`super`).

use super::super::audit_entry::AuditEntry;
use super::super::dead::{Replay, Replayed};
use super::super::hand_on::HandOn;
use super::super::instance::Turn;
use super::super::publication::Publication;
use super::super::record::{Claim, XmipJourneyRecord};

/// One write the committer decides.
pub(crate) enum Op {
    /// A record made, once: never written over.
    Make(&'static str, Vec<u8>, Vec<u8>),
    /// A Xmip Journey made, held in no queue.
    Open(Box<XmipJourneyRecord>),
    Claim {
        claim: Claim,
        lease_nanos: i128,
    },
    Reserve(Claim, i128),
    Renew {
        claims: Vec<Claim>,
        lease_nanos: i128,
    },
    Release(Claim),
    HandOn(Box<HandOn>),
    /// A Work Process's turn: its hand-on with its Instances
    /// (`super::super::instance`).
    Turn(Box<Turn>),
    IndexProcessLife(Vec<super::super::LifeIndex>, Option<u128>),
    /// A Message, its Journeys, the ones held, its Dead Message Queue entry
    /// and its audit record, in one batch, once by its Message.
    Publish(Box<Publication>),
    ReceiveInput(crate::storage::ReceiveInput),
    PublishSource(
        Option<crate::storage::Receipt>,
        [u8; 32],
        Option<crate::storage::XmipReceiveStreams>,
        Box<crate::storage::SourceWrite>,
    ),
    PublishInputs(Vec<crate::storage::BatchInput>),
    PublishBatch(xcore::XmipMessageId, Vec<Publication>),
    PublishRecords(xcore::XmipMessageId, Vec<Publication>, Vec<u128>),
    StageRecord(xcore::XmipMessageId, super::super::record::XmipStreamChunk),
    PublishInline(
        xcore::XmipMessageId,
        Vec<Publication>,
        Vec<super::super::record::XmipStreamChunk>,
    ),
    TurnInline(Box<Turn>, Vec<super::super::record::XmipStreamChunk>),
    Prepare(
        xcore::XmipMessageId,
        u64,
        Box<Publication>,
        super::super::record::XmipStreamChunk,
    ),
    Seal(xcore::XmipMessageId, u64),
    ReleasePage,
    HasPublication(xcore::XmipMessageId),
    ReleaseThrough(xcore::XmipMessageId),
    PrepareChunk(
        crate::storage::XmipStreamChunk,
        Option<crate::storage::XmipStreamRecord>,
    ),
    Maintenance,
    RenewRecords(xcore::XmipMessageId),
    DiscardRecord(xcore::XmipMessageId, xcore::XmipStreamId),
    /// An entry's Journeys written and the entry taken out, audited.
    Replay(Box<Replay>),
    Audit(Box<AuditEntry>),
    /// The keeper kept every audit record before this number: forget those
    /// still here.
    Kept(u64),
    Delivered(String, u128),
}

/// What a write decided.
pub(crate) enum Done {
    Written,
    Claim(super::super::Reservation),
    /// The claims a Publication's node holds of those it asked for.
    Claims(Vec<Claim>),
    Yes(bool),
    Replayed(Replayed),
}
