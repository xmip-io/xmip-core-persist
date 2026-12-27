//! The final decision a Receive source receipt must accompany.
use super::{Publication, StreamChunk};
use xcore::MessageId;
pub(super) fn checkpoint_key(source: &[u8; 32]) -> Vec<u8> {
    [b"receive/position/v1/".as_slice(), source].concat()
}

/// That the Message a claim named was published, as another.
pub(super) fn received_key(received: MessageId) -> Vec<u8> {
    let id = received.value().to_be_bytes();
    [b"receive/message/".as_slice(), &id].concat()
}

/// The original belongs to retention. Only the final conversion, if any,
/// belongs to the published Message. The receipt always hashes the original.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceiveStreams {
    /// Last accepted position of an ordered source scoped to this Location.
    pub checkpoint: Option<Box<([u8; 32], String)>>,
    pub original: xcore::StreamId,
    pub converted: Option<(xcore::StreamId, [u8; 32])>,
    /// The Message its source's claim named, where the claim names one: what a
    /// recovering source asks for, however many steps made the published
    /// Message out of it.
    pub received: Option<MessageId>,
}

/// One bounded step in the lifetime of a Receive Stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceiveInput {
    /// Append a chunk. Supply a scoped source on the first chunk only
    /// when transport authentication settles the accountable Party.
    Append(StreamChunk, Option<super::StreamRecord>, Option<[u8; 32]>),
    /// Remove one page of an unpublished attempt. Published Streams are protected.
    Discard(xcore::StreamId),
    /// Refresh the private originals and prepared input on processing progress.
    Renew(xcore::StreamId, Option<xcore::StreamId>),
    /// Recover a known legacy private child. Never infer ownership from age.
    Reindex(MessageId, xcore::StreamId),
    /// Keep a complete, authorized but refused original for correction (ADR-0013).
    Retain(xcore::StreamId, [u8; 32]),
}

/// Shared idle allowance for abandoned private Ledger data.
pub const PRIVATE_IDLE: std::time::Duration = std::time::Duration::from_secs(300);

/// Admission and minimum replay protection for one Ledger.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReceiptPolicy {
    /// Maximum number of indexed source records.
    pub limit: usize,
    /// Absent means receipts never expire.
    pub window: Option<std::time::Duration>,
}

impl ReceiptPolicy {
    /// One million entries use 88 MB for the two fixed-width values per
    /// receipt, before keys, database overhead and encryption.
    pub const DEFAULT: Self = Self {
        limit: 1_000_000,
        window: None,
    };
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceWrite {
    /// One routed or unmatched Message.
    One(Box<Publication>),
    /// Small Debatch held in memory.
    Inline(MessageId, Vec<Publication>, Vec<StreamChunk>),
    /// Debatch whose private Streams have already been written.
    Records(MessageId, Vec<Publication>, Vec<u128>),
    /// The final decision for incrementally prepared children.
    Seal(MessageId, u64),
}

impl SourceWrite {
    pub(super) fn message(&self) -> MessageId {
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
    pub streams: ReceiveStreams,
    pub write: SourceWrite,
}

impl From<Publication> for SourceWrite {
    fn from(value: Publication) -> Self {
        Self::One(Box::new(value))
    }
}
