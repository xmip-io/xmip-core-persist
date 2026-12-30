//! The requests made of a claim and the time it is held.

use super::super::record::Claim;
use super::super::watch::Position;
use super::Request;
use std::time::Duration;
use xcore::clock::nanos_u64;

impl Request {
    pub(crate) fn claim(claim: Claim, lease: Duration) -> Self {
        Self::Claim(claim, nanos_u64(lease))
    }

    pub(crate) fn claim_ahead(claim: Claim, lease: Duration) -> Self {
        Self::ClaimAhead(claim, nanos_u64(lease))
    }

    pub(crate) fn wait(
        (token, holder): (u128, Option<&str>),
        seen: &[Position],
        (bound, due): (Duration, u32),
    ) -> Self {
        let holder = holder.unwrap_or_default().to_string();
        Self::Wait(token, holder, seen.to_vec(), nanos_u64(bound), due)
    }

    pub(crate) fn renew(claims: Vec<Claim>, lease: Duration) -> Self {
        Self::Renew(claims, nanos_u64(lease))
    }
}
