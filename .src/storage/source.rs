//! The final decision a Receive source receipt must accompany.
use super::{Publication, StreamChunk};
use xcore::MessageId;

/// One bounded step in the lifetime of an identified Receive Stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceiveInput {
    /// Append a chunk. Supply a scoped source on the first chunk only
    /// when transport authentication settles the accountable Party.
    Append(StreamChunk, Option<super::StreamRecord>, Option<[u8; 32]>),
    /// Remove one page of an unpublished attempt. Published Streams are protected.
    Discard(xcore::StreamId),
}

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

impl From<Publication> for SourceWrite {
    fn from(value: Publication) -> Self {
        Self::One(Box::new(value))
    }
}
