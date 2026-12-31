//! The final decision a Receive source receipt must accompany.
use super::{Publication, XmipStreamChunk};
use xcore::XmipMessageId;
pub(super) fn checkpoint_key(source: &[u8; 32]) -> Vec<u8> {
    [b"receive/position/v1/".as_slice(), source].concat()
}

/// That the Message a claim named was published, as another.
pub(super) fn received_key(received: XmipMessageId) -> Vec<u8> {
    let id = received.value().to_be_bytes();
    [b"receive/message/".as_slice(), &id].concat()
}

/// The original belongs to retention. Only the final conversion, if any,
/// belongs to the published Message. The receipt always hashes the original.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XmipReceiveStreams {
    /// Last accepted position of an ordered source scoped to this Location.
    pub checkpoint: Option<Box<([u8; 32], String)>>,
    pub original: xcore::XmipStreamId,
    pub converted: Option<(xcore::XmipStreamId, [u8; 32])>,
    /// The Message its source's claim named, where the claim names one: what a
    /// recovering source asks for, however many steps made the published
    /// Message out of it.
    pub received: Option<XmipMessageId>,
}

/// One bounded step in the lifetime of a Receive Stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceiveInput {
    /// Append a chunk, and with the last one the Stream's record.
    Append(XmipStreamChunk, Option<super::XmipStreamRecord>),
    /// Remove one page of an unpublished attempt. Published Streams are protected.
    Discard(xcore::XmipStreamId),
    /// Refresh the private originals and prepared input on processing progress.
    Renew(xcore::XmipStreamId, Option<xcore::XmipStreamId>),
    /// Recover a known legacy private child. Never infer ownership from age.
    Reindex(XmipMessageId, xcore::XmipStreamId),
    /// Keep a complete, authorized but refused original for correction (ADR-0013).
    Retain(xcore::XmipStreamId, [u8; 32]),
}

/// Shared idle allowance for abandoned private Ledger data.
pub const PRIVATE_IDLE: std::time::Duration = std::time::Duration::from_secs(300);

/// What makes a record its source sends again known: the record's key,
/// scoped to its Location, and how long the Location keeps it, at least
/// (`receive_locations.limits`, `receipts_kept`; open problem 698).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub source: [u8; 32],
    pub kept: std::time::Duration,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceWrite {
    /// One routed or unmatched Message.
    One(Box<Publication>),
    /// Small Debatch held in memory.
    Inline(XmipMessageId, Vec<Publication>, Vec<XmipStreamChunk>),
    /// Debatch whose private Streams have already been written.
    Records(XmipMessageId, Vec<Publication>, Vec<u128>),
    /// The final decision for incrementally prepared children.
    Seal(XmipMessageId, u64),
}

impl SourceWrite {
    pub(super) fn message(&self) -> XmipMessageId {
        match self {
            Self::One(one) => one.message.message,
            Self::Inline(parent, ..) | Self::Records(parent, ..) | Self::Seal(parent, _) => *parent,
        }
    }
}

/// One input of a batch its far end sends again whole
/// (`XmipStorage::publish_inputs`): one with no record its broker assigned,
/// which would be known when it returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchInput {
    /// Of the original.
    pub digest: [u8; 32],
    pub streams: XmipReceiveStreams,
    pub write: SourceWrite,
}

impl From<Publication> for SourceWrite {
    fn from(value: Publication) -> Self {
        Self::One(Box::new(value))
    }
}
