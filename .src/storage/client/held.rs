//! A queue's places, and a sequence's head, asked of a Storage node
//! (`XmipStorage::read_held`, `XmipStorage::read_head`): the head answered
//! by the Storage node once the write that last moved it is durable there,
//! so a node sends the next of a sequence on it only then (the owner,
//! 2026-11-15: *Wait for the disk*; ADR-0018, amendment 2026-11-15).

use super::super::durable::Durable;
use super::super::hand_on::HandOn;
use super::super::hold::{Head, HeldQueue};
use super::super::wire::{Answer, Request};
use super::StorageClient;
use super::expected::expected;
use crate::PersistError;

impl StorageClient {
    pub(super) fn heads(&self, queues: &[u128], most: u32) -> Result<Vec<Head>, PersistError> {
        expected(
            self.ask(&Request::ReadHeads(queues.to_vec(), most))?,
            |answer| match answer {
                Answer::Heads(held) if held.len() == queues.len() => Ok(held
                    .into_iter()
                    .map(|held| Head { held, moving: None })
                    .collect()),
                other => Err(other),
            },
        )
    }

    /// `hand_on` handed on and the heads of `queues` read behind it, in one
    /// request, answered once each is durable on the Storage node.
    pub(super) fn handed_with_heads(
        &self,
        hand_on: HandOn,
        queues: &[u128],
        most: u32,
    ) -> Result<(bool, Durable, Vec<Head>), PersistError> {
        let asked = Request::HandOnRead(hand_on, queues.to_vec(), most);
        let (taken, held) = expected(self.ask(&asked)?, |answer| match answer {
            Answer::Yes(taken) => Ok((taken, Vec::new())),
            Answer::Heads(held) if held.len() == queues.len() => Ok((true, held)),
            other => Err(other),
        })?;
        let heads = held
            .into_iter()
            .map(|held| Head { held, moving: None })
            .collect();
        Ok((taken, Durable::kept(), heads))
    }

    /// What `queue` holds, up to `most` of its places from `from` on.
    pub(super) fn places(
        &self,
        queue: u128,
        (from, most): (u64, u32),
    ) -> Result<HeldQueue, PersistError> {
        let asked = Request::ReadHeld(queue, from, most);
        expected(self.ask(&asked)?, held_queue)
    }

    /// The sequence `queue`'s first `most` places, answered once durable
    /// on the Storage node: nothing to wait for here.
    pub(super) fn head(&self, queue: u128, most: u32) -> Result<Head, PersistError> {
        let held = expected(self.ask(&Request::ReadHead(queue, most))?, held_queue)?;
        Ok(Head { held, moving: None })
    }
}

/// A queue as the Storage node read it, or the answer that is not one.
fn held_queue(answer: Answer) -> Result<HeldQueue, Answer> {
    match answer {
        Answer::Held(queue) => Ok(queue),
        other => Err(other),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use xcore::XmipJourneyId;

    use super::super::ahead::tests::served;
    use crate::fixture::crowd::{LEASE, QUEUE, hand_on, publication};
    use crate::storage::XmipStorage;

    #[test]
    fn a_head_read_over_the_wire_is_answered_once_the_hand_on_that_moved_it_is_durable() {
        delayed(false);
    }

    #[test]
    fn batched_heads_wait_for_sync_and_preserve_missing_queues_and_order() {
        delayed(true);
    }

    #[test]
    fn a_hand_on_answers_the_heads_it_leaves_and_a_refused_one_answers_none() {
        let (server, client, _) = served(Duration::from_secs(10));
        client.publish(publication(1..4)).expect("published");
        let holder = configure::fixture::test_cluster().node_scope(0);
        let claim = client.claim(XmipJourneyId::new(1), &holder, 1, LEASE);
        let mut first = hand_on(claim.expect("asked").expect("claimed"));
        first.leaves = vec![QUEUE];
        let mut anothers = first.clone();
        anothers.claim.token ^= 1;
        let refused = client.hand_on_read(anothers, &[QUEUE], 2);
        let (taken, _, heads) = refused.expect("answered");
        assert_eq!((taken, heads.len()), (false, 0), "not its holder's");
        let handed = client.hand_on_read(first.clone(), &[QUEUE, QUEUE ^ 1], 2);
        let (taken, _, heads) = handed.expect("handed on");
        assert!(taken);
        let held: Vec<_> = heads[0].held.held.iter().map(|h| h.hold.journey).collect();
        assert_eq!(
            held,
            [XmipJourneyId::new(2), XmipJourneyId::new(3)],
            "as it left it"
        );
        assert_eq!((heads.len(), heads[1].held.count), (2, 0));
        let again = client.hand_on_read(first, &[], 2).expect("asked again");
        assert_eq!((again.0, again.2.len()), (true, 0), "asked for none");
        server.stop();
    }

    fn delayed(batch: bool) {
        let (server, client, hooks) = served(Duration::from_secs(10));
        let client = Arc::new(client);
        client.publish(publication(1..3)).expect("published");
        let holder = configure::fixture::test_cluster().node_scope(0);
        let claim = client.claim(XmipJourneyId::new(1), &holder, 1, LEASE);
        let mut first = hand_on(claim.expect("asked").expect("claimed"));
        first.leaves = vec![QUEUE];
        hooks.hold_syncs();
        let handing = {
            let client = Arc::clone(&client);
            std::thread::spawn(move || client.hand_on(first))
        };
        assert!(hooks.wait_held(Duration::from_secs(10)), "its sync held");
        let deadline = Instant::now() + Duration::from_secs(10);
        while client.read_held(QUEUE, 0, 1).expect("readable").held[0]
            .hold
            .journey
            != XmipJourneyId::new(2)
        {
            assert!(Instant::now() < deadline, "the hand-on readable");
            std::thread::yield_now();
        }
        let reading = {
            let client = Arc::clone(&client);
            std::thread::spawn(move || {
                if batch {
                    client.read_heads(&[QUEUE, QUEUE ^ 1, QUEUE], 1)
                } else {
                    client.read_head(QUEUE, 1).map(|head| vec![head])
                }
            })
        };
        // A while for an answer that would not wait for the disk.
        std::thread::sleep(Duration::from_millis(50));
        assert!(!reading.is_finished(), "unanswered while the hand-on syncs");
        hooks.release_syncs();
        let heads = reading.join().expect("joined").expect("read");
        let head = &heads[0];
        assert_eq!(
            head.held.held[0].hold.journey,
            XmipJourneyId::new(2),
            "moved"
        );
        assert!(head.moving.is_none(), "durable once answered");
        if batch {
            assert_eq!(heads.len(), 3);
            assert_eq!(heads[1].held.count, 0);
            assert_eq!(heads[2].held.held, head.held.held);
            assert_eq!(client.read_heads(&[], 1).expect("empty").len(), 0);
        }
        assert!(handing.join().expect("joined").expect("handed on").0);
        server.stop();
    }
}
