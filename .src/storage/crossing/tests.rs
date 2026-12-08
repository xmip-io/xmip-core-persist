//! A crossing record's bytes, its identifier and its order, and the wire
//! that carries it.

use super::super::wire::{Answer, Request};
use super::*;

/// The name of the test cluster's node at `place`.
fn name(place: usize) -> String {
    configure::fixture::test_cluster().node(place).name.clone()
}

/// What the test cluster's node at `node` counted outbound over `protocol`
/// to `place`, the node at one on the other side.
fn counted(node: usize, protocol: &str, place: &str) -> CrossingRecord {
    CrossingRecord {
        node: name(node),
        direction: "outbound".to_string(),
        protocol: protocol.to_string(),
        place: place.to_string(),
        peer: name(1),
        attempts: 7,
        refused: 2,
        first_unix_nanos: 1_000,
        last_unix_nanos: 9_000,
    }
}

#[test]
fn a_crossing_comes_back_from_its_bytes_and_across_the_wire_as_it_was() {
    let mut unknown = counted(0, "file", "/srv/xmip/in");
    unknown.direction = "inbound".to_string();
    unknown.peer = String::new();
    let most = CrossingRecord {
        attempts: u64::MAX,
        refused: u64::MAX - 1,
        first_unix_nanos: u64::MAX - 2,
        last_unix_nanos: u64::MAX,
        ..counted(1, "tcp", "7443")
    };
    for record in [unknown.clone(), most.clone()] {
        let back = CrossingRecord::from_bytes(&record.bytes()).expect("read");
        assert_eq!(back, record);
    }

    let written = Request::WriteCrossings(vec![unknown.clone(), most.clone()]);
    assert_eq!(written.operation(), ("write", "write_crossings"));
    assert_eq!(
        Request::ReadCrossings.operation(),
        ("read", "read_crossings")
    );
    for request in [
        written,
        Request::WriteCrossings(Vec::new()),
        Request::ReadCrossings,
    ] {
        assert_eq!(
            Request::from_bytes(&request.bytes()).expect("crossed"),
            request
        );
    }
    for answer in [
        Answer::Crossings(vec![unknown, most]),
        Answer::Crossings(Vec::new()),
    ] {
        assert_eq!(
            Answer::from_bytes(&answer.bytes()).expect("crossed"),
            answer
        );
    }
}

#[test]
fn a_crossing_s_identifier_is_its_key_s_digest_and_its_counts_are_no_part_of_it() {
    let record = counted(0, "sftp", "22");
    // The first sixteen bytes of the SHA-256 of each field of its key after
    // its length in eight bytes, big-endian: the same on every build.
    let mut key = Vec::new();
    let (node, peer) = (record.node.as_str(), record.peer.as_str());
    for part in [node, "outbound", "sftp", "22", peer] {
        key.extend_from_slice(&u64::try_from(part.len()).expect("short").to_be_bytes());
        key.extend_from_slice(part.as_bytes());
    }
    let digest = codec::digest::sha256(&key);
    let first: [u8; 16] = digest[..16].try_into().expect("sixteen bytes");
    assert_eq!(record.id(), u128::from_be_bytes(first));

    let recounted = CrossingRecord {
        attempts: 70,
        refused: 0,
        first_unix_nanos: 5,
        last_unix_nanos: 50,
        ..record.clone()
    };
    assert_eq!(recounted.id(), record.id(), "its counts are no part of it");
    let changed: [fn(&mut CrossingRecord); 5] = [
        |r| r.node = name(1),
        |r| r.direction = "inbound".to_string(),
        |r| r.protocol = "http".to_string(),
        |r| r.place = "2222".to_string(),
        |r| r.peer = String::new(),
    ];
    for change in changed {
        let mut other = record.clone();
        change(&mut other);
        assert_ne!(other.id(), record.id(), "{other:?}");
    }
    // Two keys whose fields run together alike are two keys.
    let run = |protocol: &str, place: &str| CrossingRecord {
        protocol: protocol.to_string(),
        place: place.to_string(),
        ..record.clone()
    };
    assert_ne!(run("sftp", "22").id(), run("sftp2", "2").id());
    assert_ne!(run("", "sftp22").id(), run("sftp22", "").id());
}

#[test]
fn crossings_are_ordered_by_node_direction_protocol_place_and_peer() {
    let mut inbound = counted(0, "tcp", "7443");
    inbound.direction = "inbound".to_string();
    let mut nobody = counted(0, "tcp", "7443");
    nobody.peer = String::new();
    let mut crossings = vec![
        counted(1, "file", "/a"),
        counted(0, "tcp", "7443"),
        counted(0, "tcp", "10"),
        counted(0, "http", "8080"),
        nobody.clone(),
        inbound.clone(),
    ];
    ordered(&mut crossings);
    let expected = [
        inbound,
        counted(0, "http", "8080"),
        counted(0, "tcp", "10"),
        nobody,
        counted(0, "tcp", "7443"),
        counted(1, "file", "/a"),
    ];
    assert_eq!(crossings, expected);
}

#[test]
fn storage_sets_none_of_a_crossing_s_values() {
    let record = counted(0, "tcp", "7443");
    let mut stamped = record.clone();
    stamped.stamp(123_456, Some(&counted(0, "tcp", "7443")));
    assert_eq!(stamped, record);
    stamped.stamp(654_321, None);
    assert_eq!(stamped, record);
}
