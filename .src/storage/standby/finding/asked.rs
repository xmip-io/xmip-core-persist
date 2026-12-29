//! What every other Storage node says of itself when asked.

use super::super::super::wire::{self, Answer, Request};
use super::super::error::StandbyError;
use super::super::{Standing, StorageNode};
use super::Answered;
use std::sync::Arc;
use std::time::Duration;

impl StorageNode {
    /// What each Storage node listed answers, those that do; and where it
    /// answered as this node's own process, its own place, kept
    /// ([`StorageNode::place`]).
    pub(in super::super) fn standings(&self) -> Vec<Answered> {
        self.standings_but(None)
    }

    /// [`StorageNode::standings`], the one at `but` not asked; its own place
    /// once known answered by its own standing, never over the wire, which
    /// answers the same.
    pub(super) fn standings_but(&self, but: Option<usize>) -> Vec<Answered> {
        let own = self.place();
        let answered: Vec<Answered> = self
            .listed
            .iter()
            .enumerate()
            .filter(|(place, _)| Some(*place) != but)
            .filter_map(|(place, address)| {
                let standing = if Some(place) == own {
                    self.standing()
                } else {
                    self.ask_standing(place, address).ok()?
                };
                Some(Answered {
                    place,
                    address: address.clone(),
                    standing,
                })
            })
            .collect();
        if let Some(me) = answered.iter().find(|a| a.standing.process == self.process) {
            #[expect(
                clippy::let_underscore_must_use,
                reason = "its place is kept once; found again, it is the same place"
            )]
            let _ = self.place.set(me.place);
        }
        answered
    }

    /// What the Storage node listed at `place`, `address`, is, asked within
    /// the silence: one that does not answer by then did not answer. The
    /// certificate it presented, its host checked against `address`, is
    /// kept as what it proves itself by to follow (`super::proven`).
    /// Windows takes about two seconds to refuse a connection to a loopback
    /// port nobody listens on, so a shorter bound is what keeps each round
    /// of asking, and the settling once every one listed answers again,
    /// within the silence.
    pub(super) fn ask_standing(
        &self,
        place: usize,
        address: &str,
    ) -> Result<Standing, StandbyError> {
        let started = self.clock.monotonic_nanos();
        let mut connection = self.connect(address, self.probe_budget())?;
        wire::send(&mut connection, &Request::Standing).map_err(StandbyError::Io)?;
        let answered = wire::receive::<Answer>(&mut connection).map_err(StandbyError::Io)?;
        self.presented_on(place, &connection);
        match answered {
            Some(Answer::Standing(standing)) => {
                if standing.process != self.process {
                    self.observed(place, started);
                }
                Ok(standing)
            }
            other => Err(StandbyError::Answered(Box::new(other))),
        }
    }

    /// A mutual TLS connection to the Storage node at `address`, each read
    /// bounded by `within`.
    pub(in super::super) fn connect(
        &self,
        address: &str,
        within: Duration,
    ) -> Result<tls::Guarded, StandbyError> {
        let host = address
            .rsplit_once(':')
            .map_or(address, |(host, _)| host)
            .trim_prefix('[')
            .trim_suffix(']');
        let tcp = net::connect(address, Some(self.timings.timeout.min(within)))
            .map_err(StandbyError::Net)?;
        tcp.set_read_timeout(Some(within))
            .map_err(StandbyError::Io)?;
        tls::client_with(host, tcp, Arc::clone(&self.config)).map_err(StandbyError::Tls)
    }
}
