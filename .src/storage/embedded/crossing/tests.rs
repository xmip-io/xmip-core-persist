//! The `crossing` table on the embedded Storage node: an empty table read
//! empty, every record read back in its order, one record and one index
//! entry to a key, written over with nothing read and with no sync of its
//! own, durable with the writer's next durable write; and the same over
//! the wire, where a person writes none.

use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use secret::{Held, KekName};
use xcore::XmipJourneyId;

use super::*;
use crate::fixture::crowd::{Node, node};
use crate::fixture::{Hooked, Hooks, Memory};
use crate::storage::authority::{Authority, nodes};
use crate::storage::client::{PASS_OVER, TIMEOUT};
use crate::storage::schema::{Database, TABLES, Table};
use crate::storage::{StorageClient, StorageServer, XmipStorage};

/// The columns a crossing's key is made of (`super::super::super::crossing`).
const KEY: [&str; 5] = ["node", "direction", "protocol", "place", "peer"];

/// The name of the test cluster's node at `place`.
fn name(place: usize) -> String {
    configure::fixture::test_cluster().node(place).name.clone()
}

/// What the test cluster's node at `node` counted `direction` over
/// `protocol` at `place`, the node at one on the other side: `attempts`,
/// one of them refused.
fn attempted(
    node: usize,
    direction: &str,
    (protocol, place): (&str, &str),
    attempts: u64,
) -> CrossingRecord {
    CrossingRecord {
        node: name(node),
        direction: direction.to_string(),
        protocol: protocol.to_string(),
        place: place.to_string(),
        peer: name(1),
        attempts,
        refused: 1,
        first_unix_nanos: 1_000,
        last_unix_nanos: 1_000 + attempts,
    }
}

/// The runtime database's `crossing` table, as the schema declares it.
fn table() -> Table {
    TABLES
        .into_iter()
        .find(|table| table.database == Database::Runtime && table.name == CROSSING)
        .expect("the crossing table")
}

/// How many entries the `crossing` table's index keeps in `storage`.
fn entries(storage: &Node) -> usize {
    let [index] = table().indexes else {
        panic!("one index on the crossing table");
    };
    let (first, last) = ([index.number], [index.number, 0xFF]);
    let found = storage
        .runtime()
        .scan_index_keyed(&first, &last, usize::MAX, false);
    found.expect("read").len()
}

#[test]
fn an_empty_table_reads_empty_and_every_crossing_comes_back_in_its_order() {
    let (storage, _) = node();
    assert_eq!(storage.read_crossings().expect("read"), []);
    storage.write_crossings(&[]).expect("none written");
    assert_eq!(storage.read_crossings().expect("read"), []);
    assert_eq!(entries(&storage), 0, "nothing written for none");

    assert!(
        name(0) <= name(1),
        "the test cluster's nodes by their names"
    );
    let unknown = CrossingRecord {
        peer: String::new(),
        ..attempted(0, "inbound", ("file", "/srv/xmip/in"), 2)
    };
    let written = [
        attempted(1, "outbound", ("tcp", "7443"), 3),
        attempted(0, "outbound", ("sftp", "22"), 5),
        attempted(0, "inbound", ("tcp", "7443"), 4),
        unknown.clone(),
        attempted(0, "inbound", ("file", "/srv/xmip/in"), 6),
    ];
    storage.write_crossings(&written).expect("written");
    let read = storage.read_crossings().expect("read");
    let expected = [
        unknown,
        written[4].clone(),
        written[2].clone(),
        written[1].clone(),
        written[0].clone(),
    ];
    assert_eq!(read, expected, "by node, direction, protocol, place, peer");
}

#[test]
fn a_crossing_replaces_the_record_of_its_key_and_keeps_one_index_entry() {
    let (storage, _) = node();
    let first = attempted(0, "outbound", ("sftp", "22"), 5);
    let beside = CrossingRecord {
        peer: String::new(),
        ..first.clone()
    };
    storage
        .write_crossings(&[first.clone(), beside.clone()])
        .expect("written");
    assert_eq!(entries(&storage), 2, "one entry to each key");

    // Two of one key in one write: the later in it is kept.
    let again = CrossingRecord {
        attempts: 9,
        refused: 4,
        last_unix_nanos: 9_000,
        ..first
    };
    let last = CrossingRecord {
        attempts: 11,
        ..again.clone()
    };
    storage
        .write_crossings(&[again, last.clone()])
        .expect("written over");
    let read = storage.read_crossings().expect("read");
    assert_eq!(read, [beside, last], "replaced by its key");
    assert_eq!(entries(&storage), 2, "still one entry to each key");

    let other = attempted(1, "outbound", ("sftp", "22"), 1);
    storage.write_crossings(&[other]).expect("another node's");
    assert_eq!(storage.read_crossings().expect("read").len(), 3);
    assert_eq!(entries(&storage), 3, "another key, another entry");
}

#[test]
fn a_crossing_is_written_over_with_nothing_read() {
    // Every index is on columns of the key: a record written over another
    // of its key has the entries it had, and none is taken out.
    for index in table().indexes {
        let keyed = index.columns.iter().all(|column| KEY.contains(column));
        assert!(keyed, "{} is on the key's columns", index.name);
    }
    let (storage, _) = node();
    let first = attempted(0, "inbound", ("tcp", "7443"), 2);
    storage
        .write_crossings(std::slice::from_ref(&first))
        .expect("written");
    let engine = storage.runtime().engine();
    engine.touched();
    let again = CrossingRecord {
        attempts: 8,
        ..first
    };
    storage
        .write_crossings(std::slice::from_ref(&again))
        .expect("written over");
    assert_eq!(engine.touched(), (0, 0, 0), "nothing read to write it");
    assert_eq!(storage.read_crossings().expect("read"), [again]);
}

/// An embedded Storage node whose runtime database's syncs and durable
/// writes `hooks` count.
fn hooked() -> (Embedded<Hooked<Memory>, Memory>, Arc<Hooks>) {
    let hooks = Arc::new(Hooks::default());
    let keys = Held::new(secret::fixture::Memory::default());
    let kek = KekName::new("storage").expect("a name");
    let runtime = Hooked::new(Memory::default(), &hooks);
    let node = Embedded::open(runtime, Memory::default(), Memory::default(), &keys, &kek);
    (node.expect("opened"), hooks)
}

#[test]
fn a_crossing_is_readable_at_once_and_durable_with_the_next_durable_write() {
    let (storage, hooks) = hooked();
    let before = hooks.counted();
    let written = [attempted(0, "outbound", ("sftp", "22"), 5)];
    storage.write_crossings(&written).expect("written");
    assert_eq!(
        hooks.counted(),
        before,
        "no sync, no durable write of its own"
    );
    assert_eq!(storage.read_crossings().expect("read"), written, "at once");

    // A claim is a durable write of the same database: its sync is the
    // crossing's too.
    let journey = XmipJourneyId::new(0x0199_0000_0000_7000_8000_0000_0000_00c1);
    let holder = configure::fixture::test_cluster().node_scope(0);
    let lease = Duration::from_secs(30);
    storage.claim(journey, &holder, 7, lease).expect("claimed");
    let (syncs, _) = hooks.counted();
    assert!(syncs > before.0, "synced with the next durable write");
    assert_eq!(storage.read_crossings().expect("read"), written);
}

/// A Storage node served over mutual TLS, and a client of `identity`'s.
fn served(identity: impl Fn(&Authority) -> tls::Identity) -> (StorageServer, StorageClient) {
    let keys = Held::new(secret::fixture::Memory::default());
    let kek = KekName::new("storage").expect("a name");
    let opened = Embedded::open(
        Memory::default(),
        Memory::default(),
        Memory::default(),
        &keys,
        &kek,
    )
    .expect("opened");
    let storage: Arc<dyn XmipStorage> = Arc::new(opened);
    let authority = Authority::new();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bound");
    let presented = authority.issue(&authority);
    let server = StorageServer::start(storage, listener, &presented, &nodes()).expect("served");
    let at = [server.address().to_string()];
    let client = StorageClient::new(&at, &identity(&authority), TIMEOUT, PASS_OVER).expect("one");
    (server, client)
}

#[test]
fn a_node_writes_and_reads_crossings_over_the_wire_and_a_person_writes_none() {
    let (server, client) = served(|authority| authority.issue(authority));
    assert_eq!(client.read_crossings().expect("read over the wire"), []);
    let outbound = attempted(0, "outbound", ("sftp", "22"), 5);
    let inbound = attempted(0, "inbound", ("tcp", "7443"), 3);
    client
        .write_crossings(&[outbound.clone(), inbound.clone()])
        .expect("written over the wire");
    let again = CrossingRecord {
        attempts: 6,
        ..outbound
    };
    client
        .write_crossings(std::slice::from_ref(&again))
        .expect("written over it");
    let read = client.read_crossings().expect("read over the wire");
    assert_eq!(read, [inbound.clone(), again], "replaced, in order");
    server.stop();

    let (server, person) = served(|authority| authority.issue_person(authority));
    let refused = person.write_crossings(&[inbound]);
    assert!(refused.is_err(), "a person's connection writes no crossing");
    server.stop();
}
