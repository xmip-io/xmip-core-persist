//! An audit record's fields laid out (`super`).

use codec::cursor::Cursor;
use codec::field;
use codec::form::Form;
use codec::writer::ByteWriter;

use super::super::stream::{DIGEST, read_digest, write_digest};
use super::{
    ID_MAYBE, read_id_maybe, read_text_maybe, word, word_maybe, write_id_maybe, write_text_maybe,
};

/// An audit record's fields, as its writer said it (ADR-0062).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AuditFacts {
    /// When it happened, by its writer's clock.
    pub occurred_unix_nanos: u64,
    pub action: String,
    /// Its phase and its severity, by their words as the enums name them
    /// (`ExecutionPhase::word`, `Severity::word`).
    pub phase: String,
    pub severity: String,
    /// A failure: the `failure` phase or an `error`, always kept.
    pub failed: bool,
    /// What the record says, in words, where it says anything.
    pub text: Option<String>,
    /// Its origin: the program, the machine, the process and the scope the
    /// process declared it serves.
    pub program: String,
    pub host: String,
    pub process: u32,
    pub location: Option<String>,
    /// The Message execution it belongs to, where it belongs to one.
    pub execution: Option<u128>,
    pub journey: Option<u128>,
    pub message: Option<u128>,
    /// The artifact the execution is at, spelled out: what it is, its name
    /// and its version — no reference (the owner, 2026-10-09: *In an Audit
    /// you can't have references, it should be spelled out*).
    pub artifact_kind: Option<String>,
    pub artifact_name: Option<String>,
    pub artifact_version: Option<String>,
    /// The node and the cluster it was written on, by name, as its origin's
    /// location says them.
    pub node: Option<String>,
    pub cluster: Option<String>,
    /// Whose audit chain it is in (ADR-0070 clause 5, amended 2026-10-10:
    /// *one chain per writer*), as its writer says it: the node's location,
    /// or the program's name where no node writes it
    /// (`xmip-core-audit`, `Origin::writer`).
    pub writer: String,
    /// Its number in that chain, from 1, the digest of the record before
    /// it there and its own (`super::chain`): Xmip Storage's to set, as it
    /// writes the record.
    pub position: u64,
    pub previous: [u8; DIGEST],
    pub digest: [u8; DIGEST],
    /// Its body — its record and the Message it carries — as the keeper
    /// kept it in chunks of its own, as a Stream is kept (ADR-0070,
    /// amendment 2026-10-10): its length, its chunks and the SHA-256 of its
    /// bytes, taken as the chunks pass. Xmip Storage's to set.
    pub body_length: u64,
    pub body_chunks: u32,
    pub body_digest: [u8; DIGEST],
    /// When the audit keeper kept it in the audit database:
    /// Xmip Storage's to set.
    pub kept_unix_nanos: u64,
}

impl Form for AuditFacts {
    fn capacity(&self) -> usize {
        // Its four times and numbers, its count of chunks and its process,
        // its flag, three identifiers and three digests.
        let fixed = 4 * 8 + 2 * 4 + 1 + 3 * ID_MAYBE + 3 * DIGEST;
        let words = [
            &self.action,
            &self.phase,
            &self.severity,
            &self.program,
            &self.host,
            &self.writer,
        ];
        let maybe = [
            &self.text,
            &self.location,
            &self.artifact_kind,
            &self.artifact_name,
            &self.artifact_version,
            &self.node,
            &self.cluster,
        ];
        fixed
            + words.iter().map(|text| word(text)).sum::<usize>()
            + maybe
                .iter()
                .map(|text| word_maybe(text.as_ref()))
                .sum::<usize>()
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.u64_be(self.occurred_unix_nanos);
        for text in [&self.action, &self.phase, &self.severity] {
            field::text(out, text);
        }
        out.byte(u8::from(self.failed));
        write_text_maybe(out, self.text.as_deref());
        field::text(out, &self.program);
        field::text(out, &self.host);
        out.u32_be(self.process);
        write_text_maybe(out, self.location.as_deref());
        for id in [self.execution, self.journey, self.message] {
            write_id_maybe(out, id);
        }
        for text in [
            &self.artifact_kind,
            &self.artifact_name,
            &self.artifact_version,
        ] {
            write_text_maybe(out, text.as_deref());
        }
        write_text_maybe(out, self.node.as_deref());
        write_text_maybe(out, self.cluster.as_deref());
        field::text(out, &self.writer);
        out.u64_be(self.position);
        write_digest(out, &self.previous);
        write_digest(out, &self.digest);
        out.u64_be(self.body_length);
        out.u32_be(self.body_chunks);
        write_digest(out, &self.body_digest);
        out.u64_be(self.kept_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            occurred_unix_nanos: cursor.u64_be()?,
            action: field::read_text(cursor)?,
            phase: field::read_text(cursor)?,
            severity: field::read_text(cursor)?,
            failed: cursor.byte()? != 0,
            text: read_text_maybe(cursor)?,
            program: field::read_text(cursor)?,
            host: field::read_text(cursor)?,
            process: cursor.u32_be()?,
            location: read_text_maybe(cursor)?,
            execution: read_id_maybe(cursor)?,
            journey: read_id_maybe(cursor)?,
            message: read_id_maybe(cursor)?,
            artifact_kind: read_text_maybe(cursor)?,
            artifact_name: read_text_maybe(cursor)?,
            artifact_version: read_text_maybe(cursor)?,
            node: read_text_maybe(cursor)?,
            cluster: read_text_maybe(cursor)?,
            writer: field::read_text(cursor)?,
            position: cursor.u64_be()?,
            previous: read_digest(cursor)?,
            digest: read_digest(cursor)?,
            body_length: cursor.u64_be()?,
            body_chunks: cursor.u32_be()?,
            body_digest: read_digest(cursor)?,
            kept_unix_nanos: cursor.u64_be()?,
        })
    }
}
