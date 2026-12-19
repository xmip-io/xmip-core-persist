//! Visit primaries before standbys and unreachable stores, retaining round-robin
//! order for ties. The common one-store and paired paths allocate no queue.

use super::Asked;
use std::collections::VecDeque;

type Visit = (usize, bool);

pub(super) enum Order {
    Inline([Option<Visit>; 2]),
    Many(VecDeque<Visit>),
}

impl Order {
    pub(super) fn pinned(index: usize) -> Self {
        Self::Inline([Some((index, false)), None])
    }

    pub(super) fn ranked(indices: impl Iterator<Item = usize>, rank: impl Fn(usize) -> u8) -> Self {
        let mut visits = indices.map(|index| (index, true));
        let mut pair = [visits.next(), visits.next()];
        if let Some(third) = visits.next() {
            let mut queue: VecDeque<_> = pair
                .into_iter()
                .flatten()
                .chain([third])
                .chain(visits)
                .collect();
            queue
                .make_contiguous()
                .sort_by_key(|&(index, _)| rank(index));
            return Self::Many(queue);
        }
        if let [Some((a, _)), Some((b, _))] = pair
            && rank(a) > rank(b)
        {
            pair.swap(0, 1);
        }
        Self::Inline(pair)
    }

    // Only a first standby refusal gets another turn, behind all other stores.
    // The slot it just vacated is available even if both peers refuse (ADR-0056).
    pub(super) fn again(&mut self, index: usize, first: bool, failure: &Asked) {
        if first && matches!(failure, Asked::Standby(_)) {
            let visit = (index, false);
            match self {
                Self::Inline([slot @ None, _] | [_, slot]) => *slot = Some(visit),
                Self::Many(queue) => queue.push_back(visit),
            }
        }
    }
}

impl Iterator for Order {
    type Item = Visit;

    fn next(&mut self) -> Option<Visit> {
        match self {
            Self::Inline([first, second]) => std::mem::replace(first, second.take()),
            Self::Many(queue) => queue.pop_front(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Asked, Order};

    #[test]
    fn inline_and_larger_orders_keep_ties_and_retry_each_standby_once() {
        for size in 1..=6 {
            let mut order = Order::ranked(0..size, |index| u8::from(index == 0));
            assert_eq!(matches!(order, Order::Inline(_)), size <= 2);
            let mut seen = Vec::new();
            while let Some((index, first)) = order.next() {
                seen.push((index, first));
                order.again(index, first, &Asked::Standby(String::new()));
                assert!(seen.len() <= 2 * size);
            }
            let expected: Vec<_> = [true, false]
                .into_iter()
                .flat_map(|first| (1..size).chain([0]).map(move |index| (index, first)))
                .collect();
            assert_eq!(seen, expected);
        }
    }

    #[test]
    fn a_pinned_statement_never_retries_or_changes_store() {
        let mut order = Order::pinned(3);
        assert_eq!(order.next(), Some((3, false)));
        order.again(3, false, &Asked::Standby(String::new()));
        assert_eq!(order.next(), None);
    }
}
