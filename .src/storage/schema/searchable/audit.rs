//! The tables of the audit database.

use super::super::{Column, Index, Kind};
use super::{column, index, maybe};

pub(in super::super) const AUDIT: &[Column] = &[
    column("id", Kind::Identifier),
    column("occurred_at", Kind::Time),
    column("kept_at", Kind::Time),
    column("action", Kind::Text),
    column("phase", Kind::Word),
    column("severity", Kind::Word),
    column("failed", Kind::Flag),
    maybe("message_text", Kind::LongText),
    column("program", Kind::Text),
    column("host", Kind::Text),
    column("process", Kind::Count),
    maybe("location", Kind::Text),
    maybe("execution", Kind::Identifier),
    maybe("journey", Kind::Identifier),
    maybe("message", Kind::Identifier),
    maybe("artifact_kind", Kind::Word),
    maybe("artifact_name", Kind::Text),
    maybe("artifact_version", Kind::Text),
    maybe("node", Kind::Text),
    maybe("cluster", Kind::Text),
    column("writer", Kind::Text),
    column("position", Kind::Number),
    column("previous_digest", Kind::Bytes),
    column("digest", Kind::Bytes),
    column("body_length", Kind::Number),
    column("body_chunks", Kind::Count),
    column("body_digest", Kind::Bytes),
];

/// By when; by the Journey, the Message, the artifact; the failures; and
/// each writer's audit chain in its order, for the walk that verifies it
/// (ADR-0070 clause 5).
pub(in super::super) const AUDIT_INDEXES: &[Index] = &[
    index(11, "audit_occurred", &["occurred_at"]),
    index(12, "audit_journey", &["journey"]),
    index(13, "audit_message", &["message"]),
    index(14, "audit_artifact", &["artifact_name", "occurred_at"]),
    Index {
        only: Some("failed"),
        ..index(15, "audit_failed", &["failed", "occurred_at"])
    },
    index(19, "audit_chain", &["writer", "position"]),
];

pub(in super::super) const AUDIT_STREAM: &[Column] = &[
    column("audit", Kind::Identifier),
    column("stream", Kind::Identifier),
    column("length", Kind::Number),
    column("chunks", Kind::Count),
    column("digest", Kind::Bytes),
    column("written_at", Kind::Time),
];
