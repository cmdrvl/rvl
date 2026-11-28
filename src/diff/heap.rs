// Total change (L1) and top-K contributor heap (bd-37b)

use std::cmp::Ordering;
use std::cmp::Reverse;
use std::collections::BinaryHeap;

pub const MAX_CONTRIBUTORS: usize = 25;

#[derive(Debug, Clone)]
pub struct Contributor<T> {
    pub id: T,
    pub old: f64,
    pub new: f64,
    pub delta: f64,
    pub contribution: f64,
    pub tie_break: u64,
}

impl<T> Contributor<T> {
    pub fn new(id: T, old: f64, new: f64, delta: f64, contribution: f64, tie_break: u64) -> Self {
        Self {
            id,
            old,
            new,
            delta,
            contribution,
            tie_break,
        }
    }
}

/// Which computed quantity left the f64 range although both input values were finite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverflowQuantity {
    /// A numeric input token exceeded the bounded exact-decimal contract.
    Input,
    /// `new - old` for one cell.
    Delta,
    /// The running sum of contributions.
    TotalChange,
}

impl OverflowQuantity {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Input => "input",
            Self::Delta => "delta",
            Self::TotalChange => "total_change",
        }
    }
}

#[derive(Debug)]
pub struct DiffAccumulator<T> {
    pub total_change: f64,
    pub max_abs_delta: f64,
    pub top: TopContributors<T>,
    /// The first cell, in observation order, at which a delta or the running total stopped being
    /// finite. When set there is no verdict: the caller must refuse.
    pub overflow: Option<(T, OverflowQuantity)>,
}

impl<T: Ord> DiffAccumulator<T> {
    pub fn new(max: usize) -> Self {
        Self {
            total_change: 0.0,
            max_abs_delta: 0.0,
            top: TopContributors::new(max),
            overflow: None,
        }
    }

    pub fn with_default_max() -> Self {
        Self::new(MAX_CONTRIBUTORS)
    }

    pub fn observe(
        &mut self,
        id: T,
        old: f64,
        new: f64,
        delta: f64,
        contribution: f64,
        tie_break: u64,
    ) {
        // Finite inputs can still give an infinite delta or sum: that is recorded below, in
        // every build profile, and is never asserted away.
        debug_assert!(contribution >= 0.0, "contribution must be non-negative");

        let abs_delta = delta.abs();
        if abs_delta > self.max_abs_delta {
            self.max_abs_delta = abs_delta;
        }

        self.total_change += contribution;

        if self.overflow.is_none() && (!delta.is_finite() || !self.total_change.is_finite()) {
            let quantity = if delta.is_finite() {
                OverflowQuantity::TotalChange
            } else {
                OverflowQuantity::Delta
            };
            self.overflow = Some((id, quantity));
            return;
        }

        if contribution > 0.0 {
            self.top.push(Contributor::new(
                id,
                old,
                new,
                delta,
                contribution,
                tie_break,
            ));
        }
    }
}

#[derive(Debug)]
pub struct TopContributors<T> {
    max: usize,
    heap: BinaryHeap<Reverse<HeapItem<T>>>,
}

impl<T: Ord> TopContributors<T> {
    pub fn new(max: usize) -> Self {
        Self {
            max,
            heap: BinaryHeap::new(),
        }
    }

    pub fn max(&self) -> usize {
        self.max
    }

    pub fn len(&self) -> usize {
        self.heap.len()
    }

    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    pub fn min_contribution(&self) -> Option<f64> {
        self.heap
            .peek()
            .map(|entry| entry.0.contributor.contribution)
    }

    pub fn push(&mut self, contributor: Contributor<T>) {
        if self.max == 0 {
            return;
        }

        self.heap.push(Reverse(HeapItem { contributor }));
        if self.heap.len() > self.max {
            self.heap.pop();
        }
    }

    pub fn into_vec(self) -> Vec<Contributor<T>> {
        self.heap
            .into_iter()
            .map(|entry| entry.0.contributor)
            .collect()
    }
}

#[derive(Debug)]
struct HeapItem<T> {
    contributor: Contributor<T>,
}

impl<T: Ord> PartialEq for HeapItem<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<T: Ord> Eq for HeapItem<T> {}

impl<T: Ord> PartialOrd for HeapItem<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Greater means "kept longer": the larger contribution, then, for ties, the SMALLER id. For
/// cells that is PLAN_RVL.md's total order (row_id asc, then raw column bytes asc), the same one
/// used for display, so which tied cells survive the top-K cap does not depend on the order
/// they were observed in (the header's column order). `tie_break` only separates equal ids.
impl<T: Ord> Ord for HeapItem<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.contributor
            .contribution
            .total_cmp(&other.contributor.contribution)
            .then_with(|| other.contributor.id.cmp(&self.contributor.id))
            .then_with(|| other.contributor.tie_break.cmp(&self.contributor.tie_break))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn contributor(
        id: &'static str,
        old: f64,
        new: f64,
        delta: f64,
        contribution: f64,
        tie_break: u64,
    ) -> Contributor<&'static str> {
        Contributor::new(id, old, new, delta, contribution, tie_break)
    }

    #[test]
    fn topk_keeps_largest_contributions() {
        let mut top = TopContributors::new(2);
        top.push(contributor("a", 0.0, 1.0, 1.0, 1.0, 1));
        top.push(contributor("b", 0.0, 5.0, 5.0, 5.0, 2));
        top.push(contributor("c", 0.0, 3.0, 3.0, 3.0, 3));

        let mut values: Vec<f64> = top.into_vec().into_iter().map(|c| c.contribution).collect();
        values.sort_by(|a, b| a.total_cmp(b));
        assert_eq!(values, vec![3.0, 5.0]);
    }

    #[test]
    fn topk_tie_break_keeps_earlier_entry() {
        let mut top = TopContributors::new(1);
        top.push(contributor("first", 0.0, 2.0, 2.0, 2.0, 1));
        top.push(contributor("second", 0.0, 2.0, 2.0, 2.0, 2));

        let kept = top.into_vec();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].id, "first");
    }

    #[test]
    fn topk_ties_keep_the_smallest_ids_whatever_the_observation_order() {
        // Observed in an order that contradicts id order: the survivors still follow the ids.
        for order in [["c", "b", "a"], ["b", "c", "a"], ["a", "b", "c"]] {
            let mut top = TopContributors::new(2);
            for (seen, id) in order.iter().enumerate() {
                top.push(contributor(id, 0.0, 2.0, 2.0, 2.0, seen as u64));
            }
            let mut kept: Vec<&str> = top.into_vec().into_iter().map(|c| c.id).collect();
            kept.sort_unstable();
            assert_eq!(kept, ["a", "b"], "observed {order:?}");
        }
    }

    #[test]
    fn accumulator_tracks_totals_and_max() {
        let mut acc = DiffAccumulator::new(2);
        acc.observe("a", 0.0, 1.5, 1.5, 1.5, 1);
        acc.observe("b", 0.0, -3.0, -3.0, 3.0, 2);
        acc.observe("c", 0.0, 0.0, 0.0, 0.0, 3);

        assert_eq!(acc.total_change, 4.5);
        assert_eq!(acc.max_abs_delta, 3.0);
        assert_eq!(acc.top.len(), 2);
    }
}
