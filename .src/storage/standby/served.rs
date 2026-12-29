//! What a Storage node of several is to those asking it (`super`): what it
//! stands as, its databases lent to one operation at a time while it is the
//! primary, Xmip Storage as it serves the others and as its own node reaches
//! it, and what it says of itself.

use core::mem::DropGuard;
use std::cell::Cell;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use xcore::lock::Locked;

use super::super::XmipStorage;
use super::super::client::StorageClient;
use super::super::schema::DatabaseVersion;
use super::super::watch::Waiter;
use super::shipped::total;
use super::{DATABASES, Delegated, Follower, Lent, Role, Standing, StorageNode};
use crate::PersistError;

/// One operation's loan of a primary's databases, given back as it drops,
/// when the operation ends.
pub(super) fn lending<N: Deref<Target = StorageNode>>(node: N) -> DropGuard<N, fn(N)> {
    node.lent.fetch_add(1, Ordering::SeqCst);
    let given_back: fn(N) = |node| {
        if node.lent.fetch_sub(1, Ordering::SeqCst) == 1 && (node.stopping() || !node.authorized())
        {
            node.notify_settled();
        }
    };
    DropGuard::new(node, given_back)
}

impl StorageNode {
    /// What it is now, as it answers anyone asking: a primary that is
    /// stopping is the primary no more.
    #[must_use]
    pub fn standing(&self) -> Standing {
        let held = self.held();
        Standing {
            process: self.process,
            primary: matches!(held.role, Role::Primary(_)) && !self.stopping() && self.authorized(),
            stopping: matches!(held.role, Role::Primary(_))
                && self.stopping()
                && !self.handed.load(Ordering::SeqCst),
            epoch: held.epoch.max(held.promised),
            history: self.copies.history(),
            next: self.copies.standing(),
            bootstrap: self.bootstrap(),
        }
    }

    /// What it is, as a node or another Storage node asking it is answered:
    /// a successor between its answer that it kept its epoch and serving
    /// answers once it serves, or cannot, so a node asking it on the
    /// connection it kept is answered by the primary it turned into, never
    /// told it is a standby and failed (open problem 139).
    #[must_use]
    pub fn standing_asked(&self) -> Standing {
        self.held_while_succeeding();
        self.standing()
    }

    /// Held while it succeeds its primary, and is not serving yet: from its
    /// answer that it kept its epoch until it serves or cannot, the silence
    /// at the most.
    fn held_while_succeeding(&self) {
        if self.succeeding.load(Ordering::SeqCst) {
            self.settle_while(self.silence(), || {
                self.succeeding.load(Ordering::SeqCst) && !self.is_primary()
            });
        }
    }

    /// Wait until it serves — the primary, its writes confirmed — or begins
    /// to follow one that does, `most` at the longest, or until `waiter` or
    /// it is stopped: whether one serves. Told as its role, its primary's
    /// first frame and its standby's first receipt come (`super::role`).
    pub(in crate::storage) fn serves_within(
        self: &Arc<Self>,
        most: Duration,
        waiter: &Waiter,
    ) -> bool {
        let following = || self.is_following();
        // The primary it follows as it is asked may be the one that died:
        // only one it begins to follow from here on is news.
        let apart = Cell::new(!following());
        let serves = || {
            if !following() {
                apart.set(true);
                return self.is_primary() && self.confirmed();
            }
            apart.get()
        };
        self.settled_within(most, waiter, serves)
    }

    /// Whether it has a primary now: it is the one, or follows it.
    #[must_use]
    pub fn has_primary(&self) -> bool {
        self.is_primary() || self.is_following()
    }

    /// Wait until it has a primary ([`StorageNode::has_primary`]), told as
    /// its role changes, or until `waiter` or it is stopped: whether it has.
    /// What its own node waits for before it reads what only its cluster's
    /// Xmip Storage knows, however long after it the others start.
    pub fn await_primary(self: &Arc<Self>, waiter: &Waiter) -> bool {
        self.settled_within(Duration::MAX, waiter, || self.has_primary())
    }

    /// Wait until `holds`, `most` at the longest, or until `waiter` or it is
    /// stopped: whether it holds.
    fn settled_within(
        self: &Arc<Self>,
        most: Duration,
        waiter: &Waiter,
        holds: impl Fn() -> bool,
    ) -> bool {
        let node = Arc::clone(self);
        if !waiter.ending(Box::new(move || node.notify_settled())) {
            return false;
        }
        self.settle_while(most, || {
            !holds() && !self.stopping() && !waiter.is_stopped()
        });
        waiter.ended();
        !self.stopping() && holds()
    }

    /// Whether it is a standby its primary hands writes to now: it stands by
    /// a primary, and has been handed a frame on its connection to it — a
    /// beat, a write or a page — so that primary's stop in order hands over
    /// to it (`super::succession`). One that stood by and was handed nothing
    /// yet is not.
    #[must_use]
    pub fn is_following(&self) -> bool {
        matches!(self.held().role, Role::Standby(_)) && self.followed.heard()
    }

    /// Its own databases lent for one operation, while it is the primary
    /// and not stopping: held until the operation ends ([`Lent`]). Asked of
    /// a successor not serving yet, it waits until it serves; asked of one
    /// stopping, it waits until its stop has said who succeeds it, its loan
    /// given back first so the drain does not wait for it, and is refused
    /// then, in words naming that one, so the node asks it next and its
    /// operation is answered, never failed through the drain (open problem
    /// 139) — held as long as the stop waits, its successor heard keeping its
    /// epoch on a slow disk (open problem 161).
    pub(super) fn lent(self: &Arc<Self>) -> Option<Lent> {
        self.held_while_succeeding();
        let lending = lending(Arc::clone(self));
        if self.stopping() {
            drop(lending);
            self.settle_while_heard(|| !self.handed.load(Ordering::SeqCst));
            return None;
        }
        if !self.authorized() {
            return None;
        }
        let primary = self.primary()?;
        Some(Lent {
            storage: primary,
            held: Some(Box::new(lending)),
        })
    }

    /// Xmip Storage as it serves a node asking it: its own databases while
    /// it is the primary, and a refusal naming its standing while it is not.
    #[must_use]
    pub fn served(self: &Arc<Self>) -> Arc<dyn XmipStorage> {
        let node = Arc::clone(self);
        Arc::new(Delegated(Box::new(move || {
            node.lent().ok_or_else(|| PersistError::Standby {
                reason: node.said(),
            })
        })))
    }

    /// Xmip Storage as the node it runs in reaches it: its own databases
    /// while it is the primary, the primary over the wire while not.
    #[must_use]
    pub fn reaching(self: &Arc<Self>) -> Arc<dyn XmipStorage> {
        let node = Arc::clone(self);
        Arc::new(Delegated(Box::new(move || {
            Ok(node.lent().unwrap_or_else(|| {
                // The client, unsized to Xmip Storage as it is handed on.
                let reaching = Arc::clone(&node.reaching);
                Lent::free(reaching)
            }))
        })))
    }

    /// The client its own work reaches the primary through while it is not
    /// one: what it says of each Storage node it asked.
    #[must_use]
    pub fn client(&self) -> &StorageClient {
        &self.reaching
    }

    /// The schema version each database holds, while it is the primary.
    #[must_use]
    pub fn versions(&self) -> Option<[DatabaseVersion; DATABASES]> {
        self.primary().map(|primary| *primary.versions())
    }

    /// Each standby it hands its writes to now, while it is the primary, by
    /// the node its certificate names, with what it handed each and how far
    /// behind each is (ADR-0052 and ADR-0056, amendments 2026-11-13): what
    /// its standing says, and what its node draws; none while it is not the
    /// primary.
    #[must_use]
    pub fn followers(&self) -> Vec<Follower> {
        if self.is_primary() {
            self.followers.following(self.copies.standing())
        } else {
            Vec::new()
        }
    }

    /// How many of the other Storage nodes listed are no ready standby of it
    /// now, while it is the primary — gone, or copied whole still — each a
    /// copy of its writes the cluster was built with and does not have; none
    /// while it is not the primary, which alone knows.
    #[must_use]
    pub fn uncopied(&self) -> usize {
        if !self.is_primary() {
            return 0;
        }
        let ready = |follower: &Follower| follower.bootstrap.is_ready();
        let ready = self.followers().iter().filter(|one| ready(one)).count();
        self.listed.len().saturating_sub(1 + ready)
    }

    /// What it is now, in words: what a node asking a standby is told, and
    /// what the node publishes of its Storage — while not the primary, how
    /// far its bootstrap is: copying, catching up or ready (ADR-0056,
    /// amendment 2026-11-12).
    #[must_use]
    pub fn said(&self) -> String {
        let uncopied = self.uncopied();
        let held = self.held();
        let next = self.copies.standing();
        let writes: u64 = total(next.map(|next| next.saturating_sub(1)));
        let bootstrap = self.bootstrap().said(next);
        let what = match &held.role {
            Role::Finding => format!(
                "a Storage node finding its primary among {}, epoch {}, {bootstrap}",
                self.listed.join(", "),
                held.epoch
            ),
            Role::Primary(_) => {
                let behind: Vec<String> = self
                    .followers
                    .following(next)
                    .iter()
                    .map(Follower::said)
                    .collect();
                let standbys = if behind.is_empty() {
                    "no standby following".to_string()
                } else {
                    format!("standbys {}", behind.join(", "))
                };
                let short = match uncopied {
                    0 => String::new(),
                    short if short + 1 == self.listed.len() => {
                        ", its writes kept on no other Storage node".to_string()
                    }
                    short => format!(", its writes not kept yet on {short} of those listed"),
                };
                format!(
                    "the primary Storage node, epoch {}, {standbys}{short}",
                    held.epoch
                )
            }
            Role::Standby(primary) => format!(
                "a standby Storage node of the primary at {primary}, epoch {}, {bootstrap}{}",
                held.epoch,
                if self.followed.heard() {
                    ""
                } else {
                    ", handed nothing yet"
                }
            ),
        };
        drop(held);
        let last = self.last.locked();
        match last.as_deref() {
            Some(last) => format!("{what}, {writes} writes held; {last}"),
            None => format!("{what}, {writes} writes held"),
        }
    }
}
