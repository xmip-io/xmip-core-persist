//! The audit records kept their window handed to the archive, then taken out
//! of the audit database (`super::super::archived`; ADR-0040, amendment
//! 2026-12-28).
//!
//! **The page just kept is what sets it going**, on the audit keeper's own
//! thread, and no timer does. A window is the least a record is kept.
//!
//! **A page is the same whenever it is taken**: [`PAGE`] records on from the
//! last one archived, or fewer that reach [`PAGE_BYTES`]. So one handed over
//! again, after a stop before it was taken out, is the item the archive
//! holds. A writer's last records, fewer than a page, stay until others fill
//! it.
//!
//! **What the archive does not take stays**, and is offered again at the
//! next page kept.

use std::collections::HashMap;
use std::io::Read as _;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use xcore::audit_chain::Head;
use xcore::clock::nanos;
use xcore::lock::Locked;
use xcore::{AuditId, XmipStreamId};

use super::super::archived::{
    ARCHIVED, ArchivedAudit, AuditArchive, AuditPage, INLINE_STREAM, XmipArchivedStream,
};
use super::super::audited::{KEPT_AUDIT_STREAM, KEPT_AUDIT_STREAMS, chunk_key, stream_key};
use super::super::chain::writers;
use super::super::columns::KEPT_AUDIT;
use super::super::kept_audit::{KEPT_AUDIT_BODY, KeptAudit, body_key};
use super::super::query::{Ask, Query};
use super::super::record::malformed;
use super::super::row;
use super::super::stream::XmipStreamRecord;
use super::super::{ChunkReader, Chunked};
use super::Embedded;
use super::keeper::{PAGE, PAGE_BYTES};
use crate::{Engine, PersistError, RecordChange};

/// The most pages archived after one page kept: more than are kept, so an
/// audit older than its window is caught up with, and never so many that
/// the records waiting to be kept wait on the archive for long.
const PAGES: usize = 4;

/// What a Storage node archives its audit by.
#[derive(Default)]
pub(super) struct Archiving {
    asked: OnceLock<(Duration, Arc<dyn AuditArchive>)>,
    /// When each writer's next page has been kept its window, where one was
    /// found and has not.
    due: Mutex<HashMap<String, u64>>,
}

/// A record taken into a page: its kept row and its Streams' records.
type Taken = (KeptAudit, Vec<XmipStreamRecord>);

/// The next page of a writer's chain.
enum Next {
    /// Fewer records than fill one.
    Filling,
    /// Whole, and kept its window from then on.
    Due(u64),
    Ready(Vec<Taken>),
}

impl<R: Engine + 'static, A: Engine> Embedded<R, A> {
    /// Each audit record handed to `archive` once it has been kept
    /// `window`, and taken out then. Said once, before it keeps any.
    pub fn archive_audit(&self, window: Duration, archive: Arc<dyn AuditArchive>) {
        self.archiving.asked.get_or_init(|| (window, archive));
    }

    /// The pages of audit records kept their window archived, up to
    /// [`PAGES`] of them, each while `still` says so.
    pub(super) fn archive_pages(&self, still: impl Fn() -> bool) -> Result<(), PersistError> {
        let Some((window, archive)) = self.archiving.asked.get() else {
            return Ok(());
        };
        let mut pages = 0;
        for writer in writers(&self.audit)? {
            while pages < PAGES && still() && self.page_archived(&writer, *window, archive)? {
                pages += 1;
            }
        }
        Ok(())
    }

    /// The next page of `writer`'s chain archived and taken out, where it
    /// has been kept `window`: whether it was.
    fn page_archived(
        &self,
        writer: &str,
        window: Duration,
        archive: &Arc<dyn AuditArchive>,
    ) -> Result<bool, PersistError> {
        let now = row::nanos(self.clock.unix_timestamp_nanos());
        let waits = |due: &u64| *due > now;
        if self.archiving.due.locked().get(writer).is_some_and(waits) {
            return Ok(false);
        }
        let after = self.archived(writer)?.unwrap_or(Head::GENESIS);
        let records = match self.next_page(writer, after, (now, row::nanos(nanos(window))))? {
            Next::Filling => return Ok(false),
            Next::Due(due) => {
                self.archiving.due.locked().insert(writer.to_string(), due);
                return Ok(false);
            }
            Next::Ready(records) => records,
        };
        let page = AuditPage {
            writer: writer.to_string(),
            after,
            records: records
                .iter()
                .map(|taken| self.handed(taken, archive.as_ref()))
                .collect::<Result<_, _>>()?,
        };
        archive.page(&page)?;
        self.taken_out(writer, page.head(), &records)?;
        Ok(true)
    }

    /// The page of `writer`'s chain after `after`, at `now`, `window` long
    /// kept each.
    fn next_page(
        &self,
        writer: &str,
        after: Head,
        (now, window): (u64, u64),
    ) -> Result<Next, PersistError> {
        let from = after.next().0;
        let asked = Query {
            ask: Ask::AuditChain {
                writer: writer.to_string(),
                from,
            },
            most: PAGE,
            newest_first: false,
        };
        let (mut records, mut bytes, mut due) = (Vec::new(), 0_u64, 0);
        for (number, id) in (from..).zip(self.searched(&asked)?) {
            let id = AuditId::new(id);
            let kept = self.kept(id)?.filter(|kept| kept.facts.position == number);
            let kept = kept.ok_or_else(|| {
                malformed(format!(
                    "the audit chain of {writer} holds no number {number}, so nothing on from \
                     it is archived"
                ))
            })?;
            let mut streams = Vec::with_capacity(kept.streams.len());
            for stream in &kept.streams {
                let record = self.kept_stream(id, *stream)?;
                streams.push(record.ok_or_else(|| lacks(id, *stream))?);
            }
            let inline = streams.iter().map(|stream| stream.length);
            bytes += kept.facts.body_length + inline.filter(|one| whole(*one)).sum::<u64>();
            due = due.max(kept.facts.kept_unix_nanos.saturating_add(window));
            records.push((kept, streams));
            if bytes >= PAGE_BYTES as u64 || records.len() == PAGE as usize {
                return Ok(if due > now {
                    Next::Due(due)
                } else {
                    Next::Ready(records)
                });
            }
        }
        Ok(Next::Filling)
    }

    /// A record as the archive is handed it, each Stream too long for its
    /// page handed over now, in parts.
    fn handed(
        &self,
        (kept, streams): &Taken,
        archive: &dyn AuditArchive,
    ) -> Result<ArchivedAudit, PersistError> {
        let from = Chunked::AuditBody(kept.id, kept.facts.body_digest);
        let mut body = Vec::new();
        ChunkReader::new(self, from, kept.facts.body_length)
            .read_to_end(&mut body)
            .map_err(|error| malformed(error.to_string()))?;
        let streams = streams
            .iter()
            .map(|record| {
                let bytes = self.stream_handed(kept.id, record, archive)?;
                let record = *record;
                Ok(XmipArchivedStream { record, bytes })
            })
            .collect::<Result<_, PersistError>>()?;
        Ok(ArchivedAudit {
            kept: kept.clone(),
            body,
            streams,
        })
    }

    /// The bytes of `record`'s Stream, where the page carries them; else
    /// each part of them handed over.
    fn stream_handed(
        &self,
        audit: AuditId,
        record: &XmipStreamRecord,
        archive: &dyn AuditArchive,
    ) -> Result<Option<Vec<u8>>, PersistError> {
        let mut read = ChunkReader::audited(self, audit, record.stream)?
            .ok_or_else(|| lacks(audit, record.stream))?;
        let unread = |error: std::io::Error| malformed(error.to_string());
        if whole(record.length) {
            let mut bytes = Vec::new();
            read.read_to_end(&mut bytes).map_err(unread)?;
            return Ok(Some(bytes));
        }
        for part in 0.. {
            let mut bytes = Vec::new();
            let mut one = (&mut read).take(PAGE_BYTES as u64);
            if one.read_to_end(&mut bytes).map_err(unread)? == 0 {
                break;
            }
            archive.stream(audit, record, part, bytes)?;
        }
        Ok(None)
    }

    /// `records`, which the archive holds, taken out of the audit database
    /// with everything kept beside them, and `writer`'s chain archived up to
    /// `head`, in one durable write.
    fn taken_out(&self, writer: &str, head: Head, records: &[Taken]) -> Result<(), PersistError> {
        let head = head.bytes().to_vec();
        let mut changes: Vec<RecordChange<'static>> =
            vec![(ARCHIVED, writer.as_bytes().to_vec(), Some(head))];
        for (kept, streams) in records {
            let id = kept.id;
            changes.push((KEPT_AUDIT, id.value().to_be_bytes().to_vec(), None));
            let body = (0..kept.facts.body_chunks).map(|at| body_key(id, at));
            changes.extend(body.map(|key| (KEPT_AUDIT_BODY, key, None)));
            for record in streams {
                let stream = record.stream;
                changes.push((KEPT_AUDIT_STREAMS, stream_key(id, stream), None));
                let chunks = (0..record.chunks).map(|at| chunk_key(id, stream, at));
                changes.extend(chunks.map(|key| (KEPT_AUDIT_STREAM, key, None)));
            }
        }
        let _keeping = self.keeping.locked();
        self.indexed((&self.audit, &self.audit_columns), changes)
    }

    /// How far `writer`'s chain is archived: `archived_audit`.
    pub(super) fn archived(&self, writer: &str) -> Result<Option<Head>, PersistError> {
        let Some(bytes) = self.audit.get(ARCHIVED, writer.as_bytes())? else {
            return Ok(None);
        };
        let head = Head::from_bytes(&bytes);
        head.map(Some)
            .ok_or_else(|| malformed("how far an audit chain is archived, not a number and digest"))
    }
}

/// Whether a Stream of `length` bytes is whole in its page.
const fn whole(length: u64) -> bool {
    length <= INLINE_STREAM
}

fn lacks(audit: AuditId, stream: XmipStreamId) -> PersistError {
    malformed(format!(
        "the audit record {audit} carries the Stream {stream}, and no row of it is kept"
    ))
}

#[cfg(test)]
mod tests;
