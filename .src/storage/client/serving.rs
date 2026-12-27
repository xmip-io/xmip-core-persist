//! When a Storage node serves again (`XmipStorage::serving`), told by the one
//! that does: each one listed is asked at once to hold a wait that names
//! nothing, and answers it as it serves — a primary now, a standby the
//! moment it is promoted and its writes are confirmed. The first answer
//! ends the rest. Nothing is asked twice and nothing sleeps: until
//! 2026-12-27 a send rested 5 to 250 ms and asked its operation again (the
//! owner: *timers is not a solution, events are*; ADR-0018, amendment
//! 2026-12-27).

use std::sync::Arc;
use std::sync::mpsc::{Sender, channel};
use std::time::Duration;

use xcore::lock::Locked;
use xcore::told::told;

use super::super::watch::{Ending, Waiter};
use super::super::wire::{Answer, Request};
use super::waiting::awaited;
use super::{Asked, StorageClient, exchange, unreachable};
use crate::PersistError;

/// What the one who waits is told.
enum Heard {
    /// A Storage node serves.
    Serves,
    /// One will not say: it is out of reach, or its hold ended.
    Silent(String),
    /// Its waiter was stopped.
    Stopped,
}

impl StorageClient {
    /// Wait until a Storage node listed serves, `within` at the longest, or
    /// until `waiter` is stopped.
    ///
    /// # Errors
    ///
    /// Where none is left that could say so.
    pub(super) fn served(
        &self,
        within: Duration,
        waiter: &Arc<Waiter>,
    ) -> Result<(), PersistError> {
        let (tell, heard) = channel();
        let asked: Vec<(usize, u128)> = (0..self.nodes.len())
            .map(|index| (index, u128::from_be_bytes(codec::random::array())))
            .collect();
        let ends = || -> Vec<Ending> {
            let each = asked.iter();
            each.map(|&(index, token)| self.ending_hold(index, token))
                .collect()
        };
        let (stopping, stopped) = (ends(), tell.clone());
        let stop = move || {
            for end in stopping {
                end();
            }
            told(stopped.send(Heard::Stopped), "a wait for Storage stopped");
        };
        if !waiter.ending(Box::new(stop)) {
            return Err(unreachable("the wait for a Storage node was stopped"));
        }
        for &(index, token) in &asked {
            self.ask_to_hold((index, token), within, tell.clone());
        }
        let mut silent = Vec::new();
        let answered = loop {
            match heard.recv() {
                Ok(Heard::Serves) => break Ok(()),
                Ok(Heard::Silent(why)) => silent.push(why),
                Ok(Heard::Stopped) | Err(_) => silent.push("stopped".to_string()),
            }
            if silent.len() >= asked.len() || waiter.is_stopped() {
                break Err(unreachable(format!(
                    "no Storage node serves: {}",
                    silent.join("; ")
                )));
            }
        };
        waiter.ended();
        if answered.is_ok() && asked.len() > 1 {
            for end in ends() {
                end();
            }
        }
        answered
    }

    /// The Storage node listed at `index` asked, on a thread of its own, to
    /// hold the wait `token`: what it came to, told by `tell`.
    fn ask_to_hold(&self, (index, token): (usize, u128), within: Duration, tell: Sender<Heard>) {
        let client = self.pinned_to(index);
        let unheard = tell.clone();
        let asking = std::thread::Builder::new()
            .name("xmip-storage-serving".to_string())
            .spawn(move || {
                let said = match client.held_until_serving((index, token), within) {
                    Ok(()) => Heard::Serves,
                    Err(why) => Heard::Silent(why),
                };
                #[expect(
                    clippy::let_underscore_must_use,
                    reason = "another Storage node answered first, and nobody hears this one"
                )]
                let _ = tell.send(said);
            });
        if let Err(failed) = asking {
            told(
                unheard.send(Heard::Silent(failed.to_string())),
                "a thread waiting for a Storage node that did not start",
            );
        }
    }

    /// What ends the wait `token` at the Storage node listed at `index`:
    /// asked of it whatever it is, since a standby is who holds one, on a
    /// thread of its own, so nobody waits for the end.
    fn ending_hold(&self, index: usize, token: u128) -> Ending {
        let client = self.pinned_to(index);
        Box::new(move || {
            let ending = std::thread::Builder::new()
                .name("xmip-storage-end-wait".to_string())
                .spawn(move || {
                    if let Ok((mut connection, _)) = client.opened(&client.nodes[index]) {
                        #[expect(
                            clippy::let_underscore_must_use,
                            reason = "a wait whose end is not heard ends at its bound; its \
                                      waiter is answered at once either way"
                        )]
                        let _ = exchange(&mut connection, &Request::EndWait(token));
                    }
                });
            told(ending, "a thread ending a wait for Storage to serve");
        })
    }

    /// The wait `token` held by the Storage node listed at `index` until it
    /// serves, its connection kept then.
    fn held_until_serving(
        &self,
        (index, token): (usize, u128),
        within: Duration,
    ) -> Result<(), String> {
        let node = &self.nodes[index];
        let silent = |why: String| format!("{}: {why}", node.address);
        let (mut connection, stands) = self
            .opened(node)
            .map_err(|failed| silent(failed.to_string()))?;
        // One of an earlier epoch serves nobody who met a later one.
        if let Err(Asked::Failed(why)) = stands {
            return Err(silent(why));
        }
        let request = Request::wait((token, None), &[], (within, 0));
        let bounds = (within.saturating_add(self.timeout), self.timeout);
        match awaited(&mut connection, &request, bounds) {
            Ok(Answer::Moved(_)) => {
                node.idle.locked().push(connection);
                Ok(())
            }
            Ok(Answer::Standby(said)) => Err(silent(said)),
            Ok(other) => Err(silent(format!("answered {other:?} to a wait"))),
            Err(failure) => Err(silent(failure.to_string())),
        }
    }
}
