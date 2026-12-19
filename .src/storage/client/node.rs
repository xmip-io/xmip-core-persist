//! One Storage node as a client lists it (`super`): the connections to it
//! no request is using, how many it held at once, until when it is passed
//! over, whether it said it is a standby, and what it last came to.

use core::mem::DropGuard;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use xcore::clock::nanos;
use xcore::lock::Locked;

use super::{Asked, Connection, Reached, unreachable};
use crate::PersistError;

/// One Storage node, the connections to it no request is using, until
/// when it is passed over, whether it said it is a standby, and what it
/// last came to.
pub(super) struct Node {
    pub(super) address: String,
    pub(super) host: String,
    pub(super) idle: Mutex<Vec<Connection>>,
    /// How many of its connections requests use now.
    asking: AtomicUsize,
    /// At most one standby preparation can borrow this idle pool.
    reaching: AtomicBool,
    /// Only simultaneous requests create demand. Counting idle connections
    /// feeds standby preparation back into the next primary's high-water mark.
    most: AtomicUsize,
    /// Until when, on the client's monotonic reading.
    passed_over: Mutex<Option<i128>>,
    pub(super) standby: AtomicBool,
    pub(super) last: Mutex<Option<Reached>>,
}

/// One request's use of a connection to a Storage node, counted while it
/// lasts.
pub(super) type Asking<'a> = DropGuard<&'a Node, fn(&Node)>;

impl Node {
    /// The Storage node at `address`, `host:port` as listed, not asked yet.
    ///
    /// # Errors
    ///
    /// Where `address` names no port.
    pub(super) fn listed(address: &str) -> Result<Self, PersistError> {
        let (host, _) = address
            .rsplit_once(':')
            .ok_or_else(|| unreachable(format!("'{address}' names no port")))?;
        Ok(Self {
            address: address.to_string(),
            host: host.trim_prefix('[').trim_suffix(']').to_string(),
            idle: Mutex::new(Vec::new()),
            asking: AtomicUsize::new(0),
            reaching: AtomicBool::new(false),
            most: AtomicUsize::new(0),
            passed_over: Mutex::new(None),
            standby: AtomicBool::new(false),
            last: Mutex::new(None),
        })
    }

    /// Count the request until its exchange ends.
    pub(super) fn asking(&self) -> Asking<'_> {
        let asking = self.asking.fetch_add(1, Ordering::Relaxed) + 1;
        self.most.fetch_max(asking, Ordering::Relaxed);
        let ended: fn(&Self) = |node| {
            node.asking.fetch_sub(1, Ordering::Relaxed);
        };
        DropGuard::new(self, ended)
    }

    /// Borrow the idle pool for a single background refresh.
    pub(super) fn refreshing(&self) -> Option<Asking<'_>> {
        if self.reaching.swap(true, Ordering::Acquire) {
            return None;
        }
        let done: fn(&Self) = |node| node.reaching.store(false, Ordering::Release);
        Some(DropGuard::new(self, done))
    }

    /// The most simultaneous requests, excluding idle connections.
    pub(super) fn most(&self) -> usize {
        self.most.load(Ordering::Relaxed)
    }

    /// `connection` to it, where `stands`, what it said it is, lets it be
    /// asked; kept, where it said it is a standby, for once it is promoted
    /// (ADR-0056, amendment 2026-11-23).
    pub(super) fn held(
        &self,
        connection: Connection,
        stands: Result<(), Asked>,
    ) -> Result<Connection, Asked> {
        match stands {
            Ok(()) => Ok(connection),
            Err(Asked::Standby(said)) => {
                self.idle.locked().push(connection);
                Err(Asked::Standby(said))
            }
            Err(failed) => Err(failed),
        }
    }

    /// Whether it is passed over at `now`, the client's monotonic reading.
    pub(super) fn passed_over(&self, now: i128) -> bool {
        let until = *self.passed_over.locked();
        until.is_some_and(|until| until > now)
    }

    /// What `asked` came to at `now`, passed over for `pass_over` where
    /// it did not answer.
    pub(super) fn answered<T>(&self, asked: &Result<T, Asked>, pass_over: Duration, now: i128) {
        let (answered, standby, said) = match asked {
            Ok(_) => (true, false, "answered"),
            Err(Asked::Standby(said)) => (false, true, said.as_str()),
            Err(Asked::Failed(said)) => {
                (false, self.standby.load(Ordering::Relaxed), said.as_str())
            }
        };
        self.standby.store(standby, Ordering::Relaxed);
        *self.passed_over.locked() = (!answered).then(|| now.saturating_add(nanos(pass_over)));
        let mut last = self.last.locked();
        let reached = last.get_or_insert_with(|| Reached {
            address: self.address.clone(),
            answered,
            standby,
            said: String::new(),
            at: now,
        });
        reached.answered = answered;
        reached.standby = standby;
        reached.at = now;
        if reached.said != said {
            reached.said.clear();
            reached.said.push_str(said);
        }
        drop(last);
    }
}

#[cfg(test)]
mod tests {
    use super::Node;

    #[test]
    fn one_refresh_at_a_time_and_only_requests_set_the_target() {
        let node = Node::listed("127.0.0.1:1234").expect("address");
        let refresh = node.refreshing().expect("first refresh");
        assert!(node.refreshing().is_none());
        assert_eq!(node.most(), 0);
        let first = node.asking();
        let second = node.asking();
        assert_eq!(node.most(), 2);
        drop((first, second, refresh));
        assert!(node.refreshing().is_some());
        let _one = node.asking();
        assert_eq!(node.most(), 2);
    }
}
