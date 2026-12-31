//! The audit keeper at work: woken by the write that leaves a record, a
//! page to a sync, and nothing passed over where a page is cut short.

use std::sync::Arc;
use std::time::{Duration, Instant};

use secret::{Held, KekName};
use xcore::{AuditId, SystemClock, XmipStreamId};

use super::*;
use crate::EncryptedStore;
use crate::fixture::{Hooked, Hooks, Memory};
use crate::storage::commit::{KEPT, sequence};
use crate::storage::{AuditEntry, AuditFacts, Audited, XmipStorage};

type Node = Embedded<Hooked<Arc<Memory>>, Hooked<Arc<Memory>>>;

const CHUNK: usize = 4096;

/// A node whose runtime and audit engines the hooks answered steer, over
/// `memory`, its three engines.
fn node(
    memory: &[Arc<Memory>; 3],
    keys: &Held<secret::fixture::Memory>,
) -> (Node, [Arc<Hooks>; 3]) {
    let kek = KekName::new("storage").expect("a name");
    let hooks: [Arc<Hooks>; 3] = Default::default();
    let [runtime, administration, audit] = [0, 1, 2].map(|at| {
        let engine = Hooked::new(Arc::clone(&memory[at]), &hooks[at]);
        EncryptedStore::open(engine, keys, &kek).expect("opened")
    });
    let node =
        Embedded::over(runtime, administration, audit, Arc::new(SystemClock)).expect("a node");
    (node, hooks)
}

fn entry(id: u128, streams: &[u128]) -> AuditEntry {
    AuditEntry {
        id: AuditId::new(id),
        body: format!("[[record]]\naudit_id = \"{id}\"\n\n").into_bytes(),
        audited: (!streams.is_empty()).then(|| Audited {
            message: b"the Message".to_vec(),
            streams: streams.iter().map(|id| XmipStreamId::new(*id)).collect(),
        }),
        facts: AuditFacts::default(),
    }
}

/// Whether the record `id` is kept, waited for ten seconds at the most.
fn kept(node: &Node, id: u128) -> bool {
    let until = Instant::now() + Duration::from_secs(10);
    while node
        .read_kept_audit(AuditId::new(id))
        .expect("read")
        .is_none()
    {
        if Instant::now() > until {
            return false;
        }
        std::thread::yield_now();
    }
    true
}

/// The identifiers a check reads of every record written, in no order.
fn written(node: &Node) -> Vec<String> {
    let mut found = Vec::new();
    node.written_audit(|_, body| found.push(String::from_utf8(body).expect("text")))
        .expect("read");
    found.sort();
    found
}

#[test]
fn a_page_is_kept_as_its_last_record_is_written_and_fewer_wait_where_they_are() {
    let (memory, keys) = (
        Default::default(),
        Held::new(secret::fixture::Memory::default()),
    );
    let node = Arc::new(node(&memory, &keys).0);
    let page = u128::from(PAGE);
    node.write_audit(&entry(1, &[])).expect("written before");
    let keeper = node.keep_audit_pages(CHUNK).expect("a keeper");
    for id in 2..page {
        node.write_audit(&entry(id, &[])).expect("written");
    }
    let first = || node.read_kept_audit(AuditId::new(1)).expect("read");
    assert_eq!(first(), None, "a page less one waits");
    node.write_audit(&entry(page, &[])).expect("written");
    assert!(
        kept(&node, page),
        "told by the write that filled it, and by nothing else"
    );
    drop(node.keeping.locked()); // its page ended
    // Taken out with the next write, which is someone else's.
    let waiting = || sequence(node.runtime(), KEPT).expect("read");
    assert_eq!(waiting(), 0);
    node.write_audit(&entry(page + 1, &[])).expect("written");
    assert_eq!(waiting(), u64::from(PAGE));
    keeper.stop();
    assert_eq!(written(&node).len(), PAGE as usize + 1, "kept and waiting");
}

#[test]
fn a_page_of_records_is_kept_in_one_durable_write() {
    let (memory, keys) = (
        Default::default(),
        Held::new(secret::fixture::Memory::default()),
    );
    let (node, [_, _, audit]) = node(&memory, &keys);
    for id in 1..=100 {
        node.write_audit(&entry(id, &[])).expect("written");
    }
    let (_, before) = audit.counted();
    assert_eq!(node.keep_audit(1000, CHUNK).expect("kept"), 100);
    let (_, after) = audit.counted();
    assert_eq!(after - before, 1, "a sync a page, never one a record");
}

#[test]
fn a_record_that_cannot_be_kept_is_passed_over_by_none_and_read_by_a_check() {
    let (memory, keys) = (
        Default::default(),
        Held::new(secret::fixture::Memory::default()),
    );
    let (node, _) = node(&memory, &keys);
    for (id, streams) in [(1, &[][..]), (2, &[99]), (3, &[])] {
        node.write_audit(&entry(id, streams)).expect("written");
    }
    assert_eq!(
        node.page_kept(PAGE, CHUNK).expect("kept"),
        1,
        "the one before"
    );
    let why = node.page_kept(PAGE, CHUNK).expect_err("its Stream is gone");
    assert!(why.to_string().contains("holds no record"), "{why}");
    assert_eq!(node.read_kept_audit(AuditId::new(3)).expect("read"), None);
    assert_eq!(written(&node).len(), 3);
}

#[test]
fn a_page_cut_short_before_it_was_taken_out_is_kept_once_after() {
    let (memory, keys) = (
        Default::default(),
        Held::new(secret::fixture::Memory::default()),
    );
    let (first, [runtime, ..]) = node(&memory, &keys);
    for id in 1..=3 {
        first.write_audit(&entry(id, &[])).expect("written");
    }
    // The records kept, and the sync of what takes them out refused: a
    // crash there leaves the node stopped, each record in both databases.
    runtime.fail_syncs(true);
    first.keep_audit(10, CHUNK).expect_err("the sync failed");
    drop(first);
    let (again, _) = node(&memory, &keys);
    assert_eq!(written(&again).len(), 3, "each once, wherever it is");
    again.write_audit(&entry(4, &[])).expect("written");
    again.keep_audit(10, CHUNK).expect("kept");
    assert_eq!(written(&again).len(), 4);
    let mut positions = Vec::new();
    for id in 1..=4 {
        let kept = again.read_kept_audit(AuditId::new(id)).expect("read");
        positions.push(kept.expect("kept").facts.position);
    }
    assert_eq!(positions, [1, 2, 3, 4], "one chain, none twice");
}
