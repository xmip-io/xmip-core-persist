//! The packet that batches a durable claim and its dependent reads.
use super::super::{Claim, Taken};
use super::expected::expected;
use super::{Answer, Request, StorageClient};
use crate::PersistError;
use std::time::Duration;

impl StorageClient {
    pub(super) fn take_read(
        &self,
        queue: u128,
        at: u64,
        claim: (xcore::XmipJourneyId, &str, u128),
        lease: Duration,
        instance: Option<u128>,
    ) -> Result<Option<Box<Taken>>, PersistError> {
        let nanos = xcore::clock::nanos_u64(lease);
        let asked = Claim::asked(claim.0, claim.1, claim.2);
        expected(
            self.ask(&Request::ClaimRead(queue, at, asked, nanos, instance))?,
            |answer| match answer {
                Answer::Taken(taken) => Ok(taken),
                other => Err(other),
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture::crowd::{LEASE, QUEUE, publication};
    use crate::storage::XmipStorage;
    use std::sync::Arc;
    use xcore::XmipJourneyId;

    #[test]
    fn a_claim_read_packet_waits_for_the_claim_to_be_durable() {
        let (server, client, hooks) = super::super::ahead::tests::served(Duration::from_secs(10));
        let client = Arc::new(client);
        client.publish(publication(1..2)).expect("published");
        hooks.hold_syncs();
        let reading = {
            let client = Arc::clone(&client);
            std::thread::spawn(move || {
                let holder = configure::fixture::test_cluster().node_scope(0);
                client.claim_read(
                    QUEUE,
                    0,
                    (XmipJourneyId::new(1), &holder, 1),
                    LEASE,
                    Some(1),
                )
            })
        };
        let held = hooks.wait_held(Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(50));
        let premature = reading.is_finished();
        hooks.release_syncs();
        assert!(held, "the claim sync was held");
        assert!(!premature, "no answer before the claim was durable");
        let taken = reading
            .join()
            .expect("joined")
            .expect("answered")
            .expect("claimed");
        let work = taken.work.expect("read");
        assert_eq!(work.claimed.place.held[0].hold.journey, taken.claim.journey);
        assert!(work.instance.is_none());
        assert!(client.release(&taken.claim).expect("released"));
        server.stop();
    }
}
