//! The same codec with a short page boundary so failures are cheap to exercise.
use super::super::{Answer, Request};
use super::{HEADER, receive, send};
use crate::fixture::crowd::{QUEUE, node, publication};
use crate::storage::{XmipStorage, XmipStreamChunk, standby::Shipped};
use codec::form::Form;
use xcore::{XmipMessageId, XmipStreamId};

const LIMIT: usize = 64;

#[test]
fn fields_can_cross_any_page_boundary_without_changing_the_wire_bytes() {
    let reply = Answer::Failed("value".repeat(55));
    let bytes = reply.bytes();
    // Build the expected frames independently using the original page layout.
    let mut expected = Vec::new();
    let mut offset = 0_u32;
    for chunk in bytes.chunks(LIMIT - HEADER) {
        let mut frame = vec![255];
        frame.extend_from_slice(&u32::try_from(bytes.len()).expect("length").to_be_bytes());
        frame.extend_from_slice(&offset.to_be_bytes());
        frame.extend_from_slice(chunk);
        net::frame::write(&mut expected, &frame).expect("frame");
        offset += u32::try_from(chunk.len()).expect("chunk length");
    }
    for split in 0..=bytes.len() {
        let (left, right) = bytes.split_at(split);
        let mut actual = Vec::new();
        let written = super::send_parts(&mut actual, &[left, &[], right], LIMIT).expect("parts");
        assert_eq!(written, bytes.len());
        assert_eq!(actual, expected);
    }
}

fn encoded(record: &impl Form) -> Vec<u8> {
    let mut bytes = Vec::new();
    send(&mut bytes, &record.bytes(), LIMIT).expect("send");
    bytes
}

#[test]
fn the_writer_sees_a_complete_ordered_batch_once_even_after_a_lost_reply() {
    let (storage, _) = node();
    let parent = XmipMessageId::new(77);
    let mut children = vec![publication(1..2), publication(2..3)];
    let mut ids = Vec::new();
    for (id, child) in (100_u128..).zip(&mut children) {
        child.message.facts.stream = Some(id);
        ids.push(id);
        storage
            .stage_record(
                parent,
                XmipStreamChunk {
                    stream: XmipStreamId::new(id),
                    index: 0,
                    bytes: vec![42].into(),
                },
            )
            .expect("stage");
    }
    let limit = children[0].bytes().len() + 64;
    let mut wire = Vec::new();
    super::records::write(
        &mut wire,
        &Request::PublishRecords(parent, children, ids),
        limit,
    )
    .expect("paged request");
    let first = 4 + u32::from_be_bytes(wire[..4].try_into().expect("length")) as usize;
    assert!(first < wire.len());
    let submit = |mut bytes: &[u8]| {
        let Some(Request::PublishRecords(parent, children, ids)) =
            super::records::read(&mut bytes, limit)?
        else {
            panic!("publication")
        };
        storage
            .publish_records(parent, children, ids)
            .expect("publish")
            .1
            .wait()
            .expect("durable");
        Ok::<(), std::io::Error>(())
    };
    assert!(submit(&wire[..first]).is_err());
    assert!(submit(&wire[..wire.len() - 1]).is_err());
    assert_eq!(storage.read_held(QUEUE, 0, 10).expect("queue").count, 0);
    for _ in 0..2 {
        submit(&wire).expect("retry");
    }
    let held = storage.read_held(QUEUE, 0, 10).expect("queue");
    assert_eq!(
        held.held
            .iter()
            .map(|h| h.hold.journey.value())
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(storage.keep_audit(10, 4096).expect("audit"), 2);
}

#[test]
fn pages_never_consume_the_next_answer_or_replica_write() {
    let reply = Answer::Failed("x".repeat(200));
    let mut wire = encoded(&reply);
    let next = Answer::Done;
    let small = encoded(&next);
    assert_eq!(&small[4..], next.bytes());
    wire.extend(small);
    let mut input = wire.as_slice();
    for expected in [reply, next] {
        assert_eq!(receive(&mut input, LIMIT).expect("answer"), Some(expected));
    }
    assert_eq!(input, b"");
    let copy = Shipped::Copy(1, 7, vec![(vec![0; 32], Some(vec![9; 256]))]);
    assert_eq!(
        receive(&mut encoded(&copy).as_slice(), LIMIT).expect("copy"),
        Some(copy)
    );
}

#[test]
fn a_missing_repeated_or_malformed_page_cannot_be_a_publication() {
    let wire = encoded(&Request::PublishBatch(
        XmipMessageId::new(9),
        vec![publication(1..2)],
    ));
    let refuses = |bytes: &[u8]| assert!(receive::<Request>(&mut &bytes[..], LIMIT).is_err());
    let width = LIMIT + 4;
    refuses(&wire[width..]);
    refuses(&wire[..width]);
    refuses(&[&wire[..width], &wire[..]].concat());
    for at in [width + 4, width + 5, width + 4 + HEADER - 1] {
        let mut bad = wire.clone();
        bad[at] ^= 1;
        refuses(&bad);
    }
    let mut huge = wire;
    huge[5..9].copy_from_slice(&u32::MAX.to_be_bytes());
    refuses(&huge);
}
