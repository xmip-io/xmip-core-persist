//! The audit past its window archived a page at a time, and taken out only
//! once the archive has it.

use std::sync::atomic::{AtomicBool, Ordering};

use secret::{Held, KekName};
use xcore::clock::Stepped;

use super::*;
use crate::EncryptedStore;
use crate::fixture::Memory;
use crate::storage::{
    AuditEntry, AuditFacts, Audited, XmipStorage, XmipStreamChunk, XmipStreamDigest,
};

type Node = Embedded<Memory, Memory>;

const WINDOW: Duration = Duration::from_hours(24);
const WRITER: &str = "cluster/node";

/// An archive that keeps what it is handed, or refuses while told to.
#[derive(Default)]
struct Kept {
    pages: Mutex<Vec<AuditPage>>,
    parts: Mutex<Vec<(u32, Vec<u8>)>>,
    refusing: AtomicBool,
}

impl AuditArchive for Kept {
    fn stream(
        &self,
        _: AuditId,
        _: &XmipStreamRecord,
        part: u32,
        bytes: Vec<u8>,
    ) -> Result<(), PersistError> {
        self.parts.locked().push((part, bytes));
        Ok(())
    }

    fn page(&self, page: &AuditPage) -> Result<(), PersistError> {
        if self.refusing.load(Ordering::Relaxed) {
            return Err(malformed("the archive is full"));
        }
        self.pages.locked().push(page.clone());
        Ok(())
    }
}

fn node() -> (Node, Arc<Stepped>, Arc<Kept>) {
    let keys = Held::new(secret::fixture::Memory::default());
    let kek = KekName::new("storage").expect("a name");
    let open = || EncryptedStore::open(Memory::default(), &keys, &kek).expect("opened");
    let clock = Arc::new(Stepped::at(1_000_000_000));
    let told: Arc<dyn xcore::Clock> = Arc::<Stepped>::clone(&clock);
    let node = Embedded::over(open(), open(), open(), told).expect("a node");
    let kept = Arc::new(Kept::default());
    let archive: Arc<dyn AuditArchive> = Arc::<Kept>::clone(&kept);
    node.archive_audit(WINDOW, archive);
    (node, clock, kept)
}

/// The records `ids` of [`WRITER`], each carrying `streams`, kept.
fn records(node: &Node, ids: std::ops::RangeInclusive<u128>, streams: &[XmipStreamId]) {
    for id in ids {
        let audited = (!streams.is_empty()).then(|| Audited {
            message: b"the Message".to_vec(),
            streams: streams.to_vec(),
        });
        node.write_audit(&AuditEntry {
            id: AuditId::new(id),
            body: format!("[[record]]\naudit_id = \"{id}\"\n\n").into_bytes(),
            audited,
            facts: AuditFacts {
                writer: WRITER.to_string(),
                ..AuditFacts::default()
            },
        })
        .expect("written");
    }
    node.keep_audit(10_000, 4096).expect("kept");
}

fn day_on(clock: &Stepped) {
    clock.pass(WINDOW + Duration::from_secs(1));
}

fn there(node: &Node, id: u128) -> bool {
    let kept = node.read_kept_audit(AuditId::new(id)).expect("read");
    kept.is_some()
}

#[test]
fn a_page_past_its_window_is_archived_and_taken_out_and_the_rest_is_chained_to_it() {
    let (node, clock, archive) = node();
    let page = u128::from(PAGE);
    records(&node, 1..=page + 1, &[]);
    node.archive_pages(|| true).expect("none due");
    assert!(archive.pages.locked().is_empty(), "kept its window first");
    assert_eq!(node.archived_audit(WRITER).expect("read"), None);

    day_on(&clock);
    node.archive_pages(|| true).expect("archived");
    let pages = archive.pages.locked().clone();
    assert_eq!(pages.len(), 1, "one record more fills no page");
    assert_eq!(pages[0].after, Head::GENESIS);
    assert_eq!(pages[0].records.len(), PAGE as usize);
    let head = pages[0].head();
    assert_eq!(head.position, u64::from(PAGE));
    assert_eq!(node.archived_audit(WRITER).expect("read"), Some(head));
    assert!(!there(&node, 1) && !there(&node, page));
    let first = node.read_kept_audit(AuditId::new(page + 1)).expect("read");
    assert_eq!(first.expect("kept").facts.previous, head.digest);
}

#[test]
fn what_the_archive_refuses_stays_and_the_same_page_is_offered_again() {
    let (node, clock, archive) = node();
    records(&node, 1..=u128::from(PAGE), &[]);
    day_on(&clock);
    archive.refusing.store(true, Ordering::Relaxed);
    let why = node.archive_pages(|| true).expect_err("refused");
    assert!(why.to_string().contains("full"), "{why}");
    assert!(there(&node, 1), "nothing is taken out");

    archive.refusing.store(false, Ordering::Relaxed);
    records(&node, 1000..=1001, &[]);
    node.archive_pages(|| true).expect("archived");
    let pages = archive.pages.locked().clone();
    assert_eq!(pages[0].records.len(), PAGE as usize, "the page it was");
    assert!(there(&node, 1000));
}

#[test]
fn a_stream_longer_than_a_page_holds_is_handed_over_in_parts_ahead_of_it() {
    let (node, clock, archive) = node();
    let bytes: Vec<u8> = (0..=u8::MAX).cycle().take(5 * 1024 * 1024).collect();
    let stream = XmipStreamId::new(7);
    let mut digest = XmipStreamDigest::default();
    let pieces: Vec<&[u8]> = bytes.chunks(64 * 1024).collect();
    for (index, piece) in (0..).zip(&pieces) {
        digest.update(piece);
        let chunk = XmipStreamChunk {
            stream,
            index,
            bytes: piece.to_vec().into(),
        };
        if index as usize + 1 < pieces.len() {
            node.write_chunk(&chunk).expect("a chunk");
            continue;
        }
        let record = XmipStreamRecord {
            stream,
            length: bytes.len() as u64,
            chunks: index + 1,
            digest: digest.clone().finish(),
            written_unix_nanos: 0,
        };
        node.write_stream(&chunk, &record).expect("the Stream");
    }
    records(&node, 1..=1, &[stream]);
    records(&node, 2..=u128::from(PAGE), &[]);
    day_on(&clock);
    node.archive_pages(|| true).expect("archived");
    let parts = archive.parts.locked().clone();
    assert_eq!(parts.iter().map(|(at, _)| *at).collect::<Vec<_>>(), [0, 1]);
    let whole: Vec<u8> = parts.iter().flat_map(|(_, part)| part.clone()).collect();
    assert!(whole == bytes, "the parts together are the Stream");
    let pages = archive.pages.locked().clone();
    assert_eq!(pages[0].records[0].streams[0].bytes, None);
    let left = node.read_kept_audit_chunk(AuditId::new(1), Some(stream), 0);
    assert_eq!(left.expect("read"), None, "its copy is taken out with it");
}
