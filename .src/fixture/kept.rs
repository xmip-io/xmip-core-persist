//! A kept audit record read back whole, for a test to compare with what
//! was written.

use crate::storage::{AuditBody, AuditEntry, AuditFacts, ChunkReader, DIGEST, XmipStorage};
use codec::form::Form;
use std::io::Read;

/// The kept audit record `id` read back whole, as a test compares it with
/// what was written: its row's fields and its body, read from its chunks
/// and held to their length and digest (`ChunkReader::audit_body`), its
/// place in its writer's chain, its body's length, chunks and digest and
/// when it was kept — the keeper's to set — left as none, as the writer
/// wrote it.
///
/// # Panics
///
/// Where it cannot be read, or its body is not the kept one.
#[must_use]
pub fn kept_as_written(storage: &dyn XmipStorage, id: xcore::AuditId) -> Option<AuditEntry> {
    let kept = storage.read_kept_audit(id).expect("read")?;
    let mut body = Vec::new();
    ChunkReader::audit_body(storage, id)
        .expect("read")
        .expect("its body")
        .read_to_end(&mut body)
        .expect("its body as kept");
    let AuditBody { body, audited } = AuditBody::from_bytes(&body).expect("a body");
    Some(AuditEntry {
        id,
        body,
        audited,
        facts: AuditFacts {
            position: 0,
            previous: [0; DIGEST],
            digest: [0; DIGEST],
            body_length: 0,
            body_chunks: 0,
            body_digest: [0; DIGEST],
            kept_unix_nanos: 0,
            ..kept.facts
        },
    })
}
