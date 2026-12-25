//! One statement, one Storage node (the owner, 2026-10-03; `super`): a
//! client over the Storage node a statement began on, every operation of
//! the statement asked of it alone.

use std::sync::{Arc, OnceLock};

use super::super::XmipStorage;
use super::{Asked, StorageClient, unreachable};
use crate::PersistError;

#[derive(Debug)]
pub(super) struct Pin {
    preferred: usize,
    chosen: OnceLock<usize>,
}

impl Pin {
    pub(super) fn index(&self) -> usize {
        *self.chosen.get_or_init(|| self.preferred)
    }

    // Serialize only the choice of store. Another caller must observe the
    // same choice even when the first reply is lost. A standby explicitly
    // refused the first Stream write, so it has no chunks to leave behind.
    pub(super) fn begin<T>(
        &self,
        client: &StorageClient,
        ask: impl Fn(usize) -> Result<T, Asked>,
    ) -> Option<Result<T, PersistError>> {
        let mut answer = None;
        self.chosen.get_or_init(|| {
            let mut index = self.preferred;
            let mut others = None;
            loop {
                let node = &client.nodes[index];
                let result = ask(index);
                node.answered(&result, client.pass_over, client.clock.monotonic_nanos());
                if matches!(result, Err(Asked::Standby(_)))
                    && let Some((next, _)) = others
                        .get_or_insert_with(|| client.ranked())
                        .find(|&(i, _)| i != self.preferred)
                {
                    index = next;
                    continue;
                }
                answer = Some(result.map_err(|failure| {
                    unreachable(format!(
                        "the statement's Storage node {} did not answer: {failure}",
                        node.address
                    ))
                }));
                return index;
            }
        });
        answer
    }
}

impl StorageClient {
    /// This client over one Storage node, for one statement: the one it is
    /// over already, or the next round robin ([`XmipStorage::pinned`]).
    pub(super) fn pinned_client(&self) -> Option<Self> {
        if let Some(pin) = &self.pinned {
            return Some(self.pinned_to(pin.index()));
        }
        Some(self.with_pin(self.turn().next()?, OnceLock::new()))
    }

    /// This client over the Storage node listed at `index` alone.
    pub(super) fn pinned_to(&self, index: usize) -> Self {
        self.with_pin(index, OnceLock::from(index))
    }

    fn with_pin(&self, index: usize, chosen: OnceLock<usize>) -> Self {
        Self {
            nodes: Arc::clone(&self.nodes),
            rotation: Arc::clone(&self.rotation),
            config: Arc::clone(&self.config),
            timeout: self.timeout,
            pass_over: self.pass_over,
            clock: Arc::clone(&self.clock),
            epoch: Arc::clone(&self.epoch),
            pinned: Some(Pin {
                preferred: index,
                chosen,
            }),
            standbys: Arc::clone(&self.standbys),
        }
    }
}

/// `storage` for one statement: a receive cycle's chunks, its Publication
/// and its Journeys asked of one Storage node, so the Publication's one
/// sync covers the chunks before it ([`XmipStorage::write_chunk`]).
#[must_use]
pub fn statement(storage: &Arc<dyn XmipStorage>) -> Arc<dyn XmipStorage> {
    storage.pinned().unwrap_or_else(|| Arc::clone(storage))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::authority::Authority;
    use crate::storage::client::{PASS_OVER, TIMEOUT};

    #[test]
    fn only_a_first_standby_refusal_can_change_the_streams_store() {
        let authority = Authority::new();
        let nodes = ["127.0.0.1:1".to_string(), "127.0.0.1:2".to_string()];
        let client = StorageClient::new(&nodes, &authority.issue(&authority), TIMEOUT, PASS_OVER)
            .expect("client");
        for standby in [true, false] {
            let statement = client.with_pin(0, OnceLock::new());
            let pin = statement.pinned.as_ref().expect("pin");
            let answer = pin
                .begin(&statement, |index| match index {
                    0 if standby => Err(Asked::Standby("following".into())),
                    0 => Err(Asked::Failed("reply lost".into())),
                    _ => Ok(index),
                })
                .expect("first write");
            assert_eq!(answer.ok(), standby.then_some(1));
            let chosen = usize::from(standby);
            assert_eq!(pin.index(), chosen);
            assert!(
                pin.begin::<()>(&statement, |_| panic!("already pinned"))
                    .is_none()
            );
            assert!(
                statement
                    .ask_each::<()>(|index| {
                        assert_eq!(index, chosen);
                        Err(Asked::Standby("no longer primary".into()))
                    })
                    .is_err()
            );
        }
    }
}
