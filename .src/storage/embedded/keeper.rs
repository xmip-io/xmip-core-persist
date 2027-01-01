//! The embedded Storage node's audit keeper (ADR-0062, amendment
//! 2026-10-01): each audit record moved from the runtime database to the
//! audit database (ADR-0070, amendment 2026-10-10) exactly once, by its identifier, and a record
//! of an act on a Message with the bytes of each of its Streams kept beside
//! it, a chunk at a time, and each Stream's row of the `audit_stream` table
//! — its length, its chunks, its digest — in the record's own write
//! (ADR-0070, `super::super::audited`) — and its body, its record and the
//! Message it carries, in chunks of its own beside its row, as a Stream is
//! kept (ADR-0070, amendment 2026-10-10; `super::super::kept_audit`).
//!
//! **A page at a time** (open problem 719; ADR-0070, amendment 2026-12-27):
//! what waits is kept in one synced write, up to [`PAGE`] records or
//! [`PAGE_BYTES`] of them, and taken out of the runtime database with the
//! next write made there, so the audit costs a sync a page and never one a
//! record. Cut short between the two, the next page finds each record kept by
//! its identifier.
use std::collections::HashSet;
use std::io::Read as _;

use xcore::lock::Locked;

use codec::form::Form;
use xcore::{AuditId, XmipStreamId};

use super::super::ChunkReader;
use super::super::audit_entry::{AuditBody, AuditEntry};
use super::super::audited::{
    KEPT_AUDIT_STREAM, KEPT_AUDIT_STREAMS, XmipKeptStream, chunk_key as kept_chunk_key, stream_key,
};
use super::super::chain::{Heads, carried_streams};
use super::super::columns::KEPT_AUDIT;
use super::super::commit::{AUDIT, CHUNK, KEPT, NEXT, Op, STREAM, sequence};
use super::super::facts::AuditFacts;
use super::super::kept_audit::{KEPT_AUDIT_BODY, KeptAudit, body_key};
use super::super::query::{Ask, Query, Span};
use super::super::record::{XmipStreamChunk, malformed};
use super::super::stream::{XmipStreamDigest, XmipStreamRecord};
use super::{Embedded, XmipStorage};
use crate::storage::stream::chunk_key;
use crate::{Engine, PersistError, RecordChange};

/// The most records one page keeps.
pub(super) const PAGE: u32 = 256;

/// The bytes of bodies and Streams a page is ended by: the record that
/// reaches them is its last.
pub(super) const PAGE_BYTES: usize = 4 * 1024 * 1024;

/// The bytes of chunks held before they are written, unsynced, ahead of the
/// page's own write.
const HELD_BYTES: usize = 1024 * 1024;

/// What one write of the keeper keeps.
#[derive(Default)]
struct Page {
    /// Each record, its Streams' rows and the chunks not written yet.
    changes: Vec<RecordChange<'static>>,
    /// The bytes of the chunks among them.
    held: usize,
    /// The bytes of every chunk of the page, written or held.
    bytes: usize,
    /// The identifiers it keeps: a record written twice is kept once.
    taken: HashSet<u128>,
    heads: Heads,
}

impl<R: Engine + 'static, A: Engine> Embedded<R, A> {
    /// Every audit record written, once: those the keeper kept, then those
    /// it has not moved yet, oldest first. Each record's facts and its body
    /// as its writer wrote it: what a check of a stopped node's audit reads
    /// (`runtime::storage::stopped`).
    ///
    /// # Errors
    ///
    /// Where one cannot be read, or is not as it was kept.
    pub fn written_audit(
        &self,
        mut each: impl FnMut(AuditFacts, Vec<u8>),
    ) -> Result<(), PersistError> {
        let _keeping = self.keeping.locked();
        let every = Query {
            ask: Ask::AuditOccurred {
                occurred: Span::ALL,
            },
            most: u32::MAX,
            newest_first: false,
        };
        for id in self.query(&every)? {
            let id = AuditId::new(id);
            let gone = || malformed(format!("the kept audit record {id} is gone"));
            let facts = self.kept(id)?.ok_or_else(gone)?.facts;
            let mut body = Vec::new();
            ChunkReader::audit_body(self, id)?
                .ok_or_else(gone)?
                .read_to_end(&mut body)
                .map_err(|error| malformed(error.to_string()))?;
            each(facts, AuditBody::from_bytes(&body)?.body);
        }
        for number in sequence(&self.runtime, KEPT)?..sequence(&self.runtime, NEXT)? {
            let entry = self.waiting(number)?;
            if self.kept(entry.id)?.is_none() {
                each(entry.facts, entry.body);
            }
        }
        Ok(())
    }

    fn waiting(&self, number: u64) -> Result<AuditEntry, PersistError> {
        self.read(AUDIT, &number.to_be_bytes())?
            .ok_or_else(|| malformed(format!("audit record {number} is gone")))
    }

    /// Move up to `most` audit records, oldest first, each body in chunks
    /// of `chunk` bytes, a page at a time: `keep_audit`. Only records whose
    /// own write is durable (`super::super::commit::recorded`), and each out
    /// of the runtime database, durable, once this returns.
    pub(super) fn keep(&self, most: u32, chunk: usize) -> Result<u32, PersistError> {
        let mut moved = 0;
        while moved < most {
            match self.page_kept((most - moved).min(PAGE), chunk)? {
                0 => break,
                kept => moved += kept,
            }
        }
        let kept = *self.keeping.locked();
        self.yes(Op::Kept(kept))?;
        Ok(moved)
    }

    /// One page of up to `most` records kept, durable; how many.
    pub(super) fn page_kept(&self, most: u32, chunk: usize) -> Result<u32, PersistError> {
        let mut keeping = self.keeping.locked();
        let next = self.committer.recorded.durable()?;
        let first = *keeping;
        let mut page = Page::default();
        let mut moved = 0;
        for number in first..next.min(first.saturating_add(u64::from(most))) {
            if page.bytes >= PAGE_BYTES {
                break;
            }
            let entry = self.waiting(number)?;
            match self.taken(&mut page, entry, chunk) {
                Ok(()) => moved += 1,
                // Those before it are kept; it stands first in the next page.
                Err(_) if moved > 0 => break,
                Err(error) => return Err(error),
            }
        }
        if moved == 0 {
            return Ok(0);
        }
        // The chains' heads moved in the records' own write (`chain`).
        let mut changes = page.changes;
        changes.extend(page.heads.moved(&self.audit)?);
        if !changes.is_empty() {
            self.indexed((&self.audit, &self.audit_columns), changes)?;
        }
        *keeping = first + u64::from(moved);
        self.committer.recorded.keep(*keeping);
        drop(keeping);
        Ok(moved)
    }

    /// `entry` taken into `page`, once by its identifier, chained as it is
    /// taken, after the last record of its writer's chain. One already kept
    /// — a page cut short before, or the same record written twice — is not
    /// kept again.
    fn taken(
        &self,
        page: &mut Page,
        mut entry: AuditEntry,
        chunk: usize,
    ) -> Result<(), PersistError> {
        let id = entry.id.value();
        let key = id.to_be_bytes().to_vec();
        if page.taken.contains(&id) || self.audit.get(KEPT_AUDIT, &key)?.is_some() {
            return Ok(());
        }
        // Every read before anything is taken: a record whose Stream is not
        // there leaves the page as it was.
        let carried = carried_streams(&entry);
        let mut streams = Vec::with_capacity(carried.len());
        for stream in &carried {
            streams.push(self.stream_carried(entry.id, *stream)?);
        }
        for record in &streams {
            self.stream_kept(page, entry.id, record)?;
        }
        // Its facts moved over, not copied: what is kept of the body after
        // reads its identifier, body and Streams alone.
        let mut kept = KeptAudit {
            id: entry.id,
            streams: carried,
            facts: std::mem::take(&mut entry.facts),
        };
        self.body_kept(page, &entry, chunk, &mut kept.facts)?;
        page.heads.link(&self.audit, &mut kept, &streams)?;
        for stream in streams {
            let key = stream_key(entry.id, stream.stream);
            let row = XmipKeptStream {
                audit: entry.id,
                stream,
            };
            page.changes
                .push((KEPT_AUDIT_STREAMS, key, Some(row.bytes())));
        }
        page.changes.push((KEPT_AUDIT, key, Some(kept.bytes())));
        page.taken.insert(id);
        Ok(())
    }

    /// `chunk` held in `page`, and what it holds written, unsynced, once it
    /// is [`HELD_BYTES`]: the page's own write, synced, after them makes
    /// them durable with it.
    fn chunk_taken(
        &self,
        page: &mut Page,
        (kind, key, bytes): (&'static str, Vec<u8>, Vec<u8>),
    ) -> Result<(), PersistError> {
        page.held += bytes.len();
        page.bytes += bytes.len();
        page.changes.push((kind, key, Some(bytes)));
        if page.held < HELD_BYTES {
            return Ok(());
        }
        page.held = 0;
        let (chunks, rows): (Vec<_>, Vec<_>) = std::mem::take(&mut page.changes)
            .into_iter()
            .partition(|(kind, ..)| [KEPT_AUDIT_STREAM, KEPT_AUDIT_BODY].contains(kind));
        page.changes = rows;
        self.audit.apply_deferred(&chunks)
    }

    /// The record of the Stream `stream` the audit record `id` carries, as
    /// Xmip Storage holds it.
    fn stream_carried(
        &self,
        id: AuditId,
        stream: XmipStreamId,
    ) -> Result<XmipStreamRecord, PersistError> {
        self.read(STREAM, &stream.value().to_be_bytes())?
            .ok_or_else(|| missing(id, stream, "no record of it"))
    }

    /// Each chunk of `stream`, which the audit record `id` carries, kept
    /// beside the record.
    fn stream_kept(
        &self,
        page: &mut Page,
        id: AuditId,
        record: &XmipStreamRecord,
    ) -> Result<(), PersistError> {
        let stream = record.stream;
        for index in 0..record.chunks {
            let chunk: XmipStreamChunk = self
                .read(CHUNK, &chunk_key(stream, index))?
                .ok_or_else(|| missing(id, stream, &format!("no chunk {index} of it")))?;
            let key = kept_chunk_key(id, stream, index);
            self.chunk_taken(page, (KEPT_AUDIT_STREAM, key, chunk.bytes()))?;
        }
        Ok(())
    }

    /// The body of `entry` kept beside it in chunks of `chunk` bytes, as a
    /// Stream's copy is, and its length, its chunks and the SHA-256 of its
    /// bytes, taken as they pass, set in `facts`.
    fn body_kept(
        &self,
        page: &mut Page,
        entry: &AuditEntry,
        chunk: usize,
        facts: &mut AuditFacts,
    ) -> Result<(), PersistError> {
        let body = entry.body_bytes();
        let mut digest = XmipStreamDigest::default();
        let mut index = 0;
        for piece in body.chunks(chunk.max(1)) {
            digest.update(piece);
            let key = body_key(entry.id, index);
            self.chunk_taken(page, (KEPT_AUDIT_BODY, key, piece.to_vec()))?;
            index += 1;
        }
        facts.body_length = body.len() as u64;
        facts.body_chunks = index;
        facts.body_digest = digest.finish();
        Ok(())
    }

    /// An audit record the keeper moved: `read_kept_audit`.
    pub(super) fn kept(&self, id: AuditId) -> Result<Option<KeptAudit>, PersistError> {
        self.audit
            .get(KEPT_AUDIT, &id.value().to_be_bytes())?
            .map(|bytes| KeptAudit::from_bytes(&bytes))
            .transpose()
            .map_err(PersistError::from)
    }

    /// A chunk of what the keeper kept beside the record `id` — its body
    /// where `stream` is `None`, else the Stream it carries — by its
    /// number: `read_kept_audit_chunk`.
    pub(super) fn kept_beside(
        &self,
        id: AuditId,
        stream: Option<XmipStreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>, PersistError> {
        match stream {
            None => self.kept_body_chunk(id, index),
            Some(stream) => {
                let chunk = self.kept_chunk(id, stream, index)?;
                Ok(chunk.map(|chunk| chunk.bytes.into()))
            }
        }
    }

    /// A chunk of a kept record's body.
    fn kept_body_chunk(&self, id: AuditId, index: u32) -> Result<Option<Vec<u8>>, PersistError> {
        self.audit.get(KEPT_AUDIT_BODY, &body_key(id, index))
    }

    /// A Stream a kept record carries: `read_kept_audit_stream`.
    pub(super) fn kept_stream(
        &self,
        id: AuditId,
        stream: XmipStreamId,
    ) -> Result<Option<XmipStreamRecord>, PersistError> {
        self.audit
            .get(KEPT_AUDIT_STREAMS, &stream_key(id, stream))?
            .map(|bytes| XmipKeptStream::from_bytes(&bytes).map(|kept| kept.stream))
            .transpose()
            .map_err(PersistError::from)
    }

    /// A chunk of a Stream a kept record carries.
    fn kept_chunk(
        &self,
        id: AuditId,
        stream: XmipStreamId,
        index: u32,
    ) -> Result<Option<XmipStreamChunk>, PersistError> {
        self.audit
            .get(KEPT_AUDIT_STREAM, &kept_chunk_key(id, stream, index))?
            .map(|bytes| XmipStreamChunk::from_bytes(&bytes))
            .transpose()
            .map_err(PersistError::from)
    }
}

fn missing(id: AuditId, stream: XmipStreamId, what: &str) -> PersistError {
    malformed(format!(
        "the audit record {id} carries the Stream {stream}, and the Ledger holds {what}"
    ))
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::sync::Arc;

    use secret::{Held, KekName};
    use xcore::{AuditId, XmipStreamId};

    use super::*;
    use crate::fixture::Memory;
    use crate::storage::{
        Ask, AuditFacts, Audited, ChunkReader, Query, XmipStorage, XmipStreamDigest,
    };
    use crate::{EncryptedStore, storage::Embedded as Node};

    fn node() -> Node<Memory, Memory> {
        let keys = Held::new(secret::fixture::Memory::default());
        let kek = KekName::new("storage").expect("name");
        Node::over(
            EncryptedStore::open(Memory::default(), &keys, &kek).expect("runtime"),
            EncryptedStore::open(Memory::default(), &keys, &kek).expect("administration"),
            EncryptedStore::open(Memory::default(), &keys, &kek).expect("audit"),
            Arc::new(xcore::SystemClock),
        )
        .expect("node")
    }

    /// `content` written as the Stream `stream` in chunks of `chunk` bytes,
    /// its record with them, as a writer writes one.
    fn written(node: &Node<Memory, Memory>, stream: XmipStreamId, content: &[u8], chunk: usize) {
        let pieces: Vec<&[u8]> = content.chunks(chunk).collect();
        let mut digest = XmipStreamDigest::default();
        let last = u32::try_from(pieces.len() - 1).expect("chunks");
        for (index, bytes) in (0..).zip(&pieces) {
            digest.update(bytes);
            let piece = XmipStreamChunk {
                stream,
                index,
                bytes: bytes.to_vec().into(),
            };
            if index < last {
                node.write_chunk(&piece).expect("chunk");
                continue;
            }
            let record = XmipStreamRecord {
                stream,
                length: content.len() as u64,
                chunks: last + 1,
                digest: digest.clone().finish(),
                written_unix_nanos: 0,
            };
            node.write_stream(&piece, &record).expect("stream");
        }
    }

    fn carrying(streams: &[u128]) -> Audited {
        Audited {
            message: b"the Message, in its one form".to_vec(),
            streams: streams.iter().map(|id| XmipStreamId::new(*id)).collect(),
        }
    }

    /// The audit record `id`, carrying `audited`, written and kept.
    fn kept(node: &Node<Memory, Memory>, id: u128, audited: Option<Audited>) -> AuditEntry {
        let entry = AuditEntry {
            id: AuditId::new(id),
            body: b"[[record]]\naction = \"publish\"\n\n".to_vec(),
            audited,
            facts: AuditFacts::default(),
        };
        node.write_audit(&entry).expect("written");
        node.keep_audit(10, 4096).expect("kept");
        crate::fixture::kept_as_written(node, entry.id).expect("kept")
    }

    fn content(length: usize, seed: usize) -> Vec<u8> {
        (0..length)
            .map(|at| u8::try_from((at + seed) % 251).expect("below 251"))
            .collect()
    }

    fn verified(node: &Node<Memory, Memory>, entry: &AuditEntry, stream: u128) -> Vec<u8> {
        let mut read = Vec::new();
        ChunkReader::audited(node, entry.id, XmipStreamId::new(stream))
            .expect("read")
            .expect("it carries it")
            .read_to_end(&mut read)
            .expect("verified");
        read
    }

    #[test]
    fn a_kept_record_carries_its_message_and_every_stream_in_chunks_of_their_own() {
        let node = node();
        let (first, second) = (content(10_000, 0), content(5_000, 7));
        written(&node, XmipStreamId::new(7), &first, 4096);
        written(&node, XmipStreamId::new(8), &second, 4096);
        // Two Sections over the first Stream, one over the second.
        let kept = kept(&node, 1, Some(carrying(&[7, 8, 7])));

        let audited = kept.audited.as_ref().expect("carried");
        assert_eq!(audited.message, b"the Message, in its one form");
        let carrying = Query {
            ask: Ask::AuditOfStream { stream: 7 },
            most: 10,
            newest_first: false,
        };
        let found = node.query(&carrying).expect("asked");
        assert_eq!(found, [kept.id.value()], "a shared Stream kept once");
        for (stream, bytes) in [(7, &first), (8, &second)] {
            let ledger = node.read_stream(XmipStreamId::new(stream)).expect("read");
            let row = node.read_kept_audit_stream(kept.id, XmipStreamId::new(stream));
            assert_eq!(row.expect("read"), ledger, "its own row, in the clear");
            assert_eq!(verified(&node, &kept, stream), *bytes);
        }
        let third = node.read_kept_audit_chunk(kept.id, Some(XmipStreamId::new(7)), 2);
        assert_eq!(third.expect("read").expect("there"), first[8192..]);
        let past = node.read_kept_audit_chunk(kept.id, Some(XmipStreamId::new(8)), 2);
        assert_eq!(past.expect("read"), None);
    }

    #[test]
    fn a_large_stream_is_kept_and_read_a_chunk_at_a_time() {
        let node = node();
        let bytes = content(64_240 * 40 + 17, 0);
        written(&node, XmipStreamId::new(8), &bytes, 64_240);
        let kept = kept(&node, 2, Some(carrying(&[8])));

        let reader = ChunkReader::audited(&node, kept.id, XmipStreamId::new(8)).expect("read");
        let mut reader = reader.expect("carried");
        let mut buffer = vec![0; 8192];
        let mut digest = XmipStreamDigest::default();
        let mut length = 0;
        loop {
            let taken = reader.read(&mut buffer).expect("verified");
            if taken == 0 {
                break;
            }
            digest.update(&buffer[..taken]);
            length += taken;
        }
        assert_eq!(length, bytes.len());
        let row = node.read_kept_audit_stream(kept.id, XmipStreamId::new(8));
        let row = row.expect("read").expect("its row");
        assert_eq!(digest.finish(), row.digest);
        let last = node.read_kept_audit_chunk(kept.id, Some(XmipStreamId::new(8)), 40);
        assert!(last.expect("read").is_some(), "41 chunks of their own");
    }

    #[test]
    fn a_changed_byte_in_a_kept_copy_is_refused_on_read_in_words() {
        let node = node();
        written(&node, XmipStreamId::new(9), &content(9_000, 0), 4096);
        let kept = kept(&node, 3, Some(carrying(&[9])));
        let (id, stream) = (kept.id, XmipStreamId::new(9));
        let changed = node.kept_chunk(id, stream, 1).expect("read");
        let mut changed = changed.expect("a second chunk");
        let mut bytes = Vec::from(changed.bytes);
        bytes[0] ^= 1;
        changed.bytes = bytes.into();
        let key = kept_chunk_key(id, stream, 1);
        node.audit()
            .put(KEPT_AUDIT_STREAM, &key, &changed.bytes())
            .expect("changed");

        let mut read = Vec::new();
        let refused = ChunkReader::audited(&node, id, stream)
            .expect("read")
            .expect("it carries it")
            .read_to_end(&mut read)
            .expect_err("not the audited Stream");
        let said = refused.to_string();
        assert!(said.starts_with("REFUSED: "), "{said}");
        assert!(said.contains("is not the audited one"), "{said}");
    }

    #[test]
    fn a_record_of_no_message_keeps_no_stream() {
        let node = node();
        let kept = kept(&node, 4, None);
        assert_eq!(kept.audited, None);
        let reader = ChunkReader::audited(&node, kept.id, XmipStreamId::new(1)).expect("read");
        assert!(reader.is_none());
    }

    #[test]
    fn a_record_whose_stream_the_ledger_does_not_hold_is_not_kept() {
        let node = node();
        let entry = AuditEntry {
            id: AuditId::new(5),
            body: Vec::new(),
            audited: Some(carrying(&[99])),
            facts: AuditFacts::default(),
        };
        node.write_audit(&entry).expect("written");
        let failed = node.keep_audit(10, 4096).expect_err("no Stream");
        assert!(failed.to_string().contains("holds no record"), "{failed}");
        assert_eq!(node.read_kept_audit(AuditId::new(5)).expect("read"), None);
    }

    #[test]
    fn a_kept_body_is_in_chunks_of_its_own_read_one_at_a_time_and_held_to_its_digest() {
        let node = node();
        let entry = AuditEntry {
            id: AuditId::new(6),
            body: content(700, 3),
            audited: Some(Audited {
                message: content(900, 5),
                streams: Vec::new(),
            }),
            facts: AuditFacts::default(),
        };
        node.write_audit(&entry).expect("written");
        assert_eq!(node.keep_audit(10, 256).expect("kept"), 1);

        let row = node.read_kept_audit(entry.id).expect("read").expect("kept");
        let length = entry.body_bytes().len() as u64;
        assert_eq!(row.facts.body_length, length);
        assert_eq!(u64::from(row.facts.body_chunks), length.div_ceil(256));
        let whole = crate::fixture::kept_as_written(&node, entry.id);
        assert_eq!(
            whole,
            Some(entry.clone()),
            "the body read back from its chunks"
        );

        let key = body_key(entry.id, 2);
        let mut changed = node
            .kept_body_chunk(entry.id, 2)
            .expect("read")
            .expect("there");
        changed[0] ^= 1;
        node.audit()
            .put(KEPT_AUDIT_BODY, &key, &changed)
            .expect("changed");
        let mut read = Vec::new();
        let refused = ChunkReader::audit_body(&node, entry.id)
            .expect("read")
            .expect("kept")
            .read_to_end(&mut read)
            .expect_err("not the audited body");
        assert!(refused.to_string().starts_with("REFUSED: "), "{refused}");
    }
}
