//! Audit records leaving the audit database for the archive, once kept their
//! retention window (ADR-0040, amendment 2026-12-28): a page of one writer's
//! chain at a time, in its order, never a record of the middle, so what is
//! left is a chain still. Xmip Storage says what goes and takes it out once
//! the archive has it; the archive itself is whoever opened the node's to
//! give ([`AuditArchive`]), for Xmip Storage names no provider.

use xcore::AuditId;
use xcore::audit_chain::Head;

use super::kept_audit::KeptAudit;
use super::stream::XmipStreamRecord;
use crate::PersistError;

/// Where the audit database keeps how far each writer's chain is archived,
/// by the writer: the number and the digest of the last record archived.
pub(crate) const ARCHIVED: &str = "audit-chain-archived";

/// The longest Stream a page carries whole. A longer one is handed over in
/// parts ahead of its page ([`AuditArchive::stream`]).
pub const INLINE_STREAM: u64 = 256 * 1024;

/// One Stream an archived record carries: its record, and its bytes where
/// they are in the page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XmipArchivedStream {
    pub record: XmipStreamRecord,
    pub bytes: Option<Vec<u8>>,
}

/// One audit record as the archive is handed it: its kept row, its body and
/// the Streams it carries, everything its digest is taken over.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchivedAudit {
    pub kept: KeptAudit,
    pub body: Vec<u8>,
    pub streams: Vec<XmipArchivedStream>,
}

/// Records of one writer's chain, one after the other.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditPage {
    pub writer: String,
    /// Where the chain stood before the first of them.
    pub after: Head,
    pub records: Vec<ArchivedAudit>,
}

impl AuditPage {
    /// Where the chain stands after the last of them.
    #[must_use]
    pub fn head(&self) -> Head {
        self.records.last().map_or(self.after, |last| Head {
            position: last.kept.facts.position,
            digest: last.kept.facts.digest,
        })
    }
}

/// Where audit records go once kept their window.
///
/// Handed the same page again after a stop between the archive and the
/// database, an archive answers as it did the first time: a page is the same
/// records whenever it is asked, and an archived item is never written over.
pub trait AuditArchive: Send + Sync {
    /// The part numbered `part`, from 0, of the Stream `stream` the record
    /// `audit` carries, kept once this returns.
    ///
    /// # Errors
    ///
    /// Where the archive could not take it.
    fn stream(
        &self,
        audit: AuditId,
        stream: &XmipStreamRecord,
        part: u32,
        bytes: Vec<u8>,
    ) -> Result<(), PersistError>;

    /// `page` kept once this returns, after every part of its Streams.
    ///
    /// # Errors
    ///
    /// Where the archive could not take it: its records stay in the audit
    /// database, and are offered again.
    fn page(&self, page: &AuditPage) -> Result<(), PersistError>;
}
