//! The requests made of a claim and the time it is held.

use super::super::record::Claim;
use super::super::row::span_nanos;
use super::super::watch::Position;
use super::Request;
use std::time::Duration;

impl Request {
    pub(crate) fn claim(claim: Claim, lease: Duration) -> Self {
        Self::Claim(claim, span_nanos(lease))
    }

    pub(crate) fn claim_ahead(claim: Claim, lease: Duration) -> Self {
        Self::ClaimAhead(claim, span_nanos(lease))
    }

    pub(crate) fn wait(
        (token, holder): (u128, Option<&str>),
        seen: &[Position],
        (bound, due): (Duration, u32),
    ) -> Self {
        let holder = holder.unwrap_or_default().to_string();
        Self::Wait(token, holder, seen.to_vec(), span_nanos(bound), due)
    }

    pub(crate) fn renew(claims: Vec<Claim>, lease: Duration) -> Self {
        Self::Renew(claims, span_nanos(lease))
    }
}
