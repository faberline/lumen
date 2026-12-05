//! An int64 field's index: each value's doc bitmap in value order and the doc-to-value forward map, exact in i64, in memory only.

use std::collections::BTreeMap;
use std::ops::Bound;

use roaring::RoaringBitmap;

use crate::index::domain::fast_hash::FastHashMap;

/// An `int64` field: the docs of each exact `i64` value, and the value of each doc.
/// A doc holds at most one value.
#[derive(Debug, Default)]
pub(in crate::index) struct Int64Index {
    pub(in crate::index) values: BTreeMap<i64, RoaringBitmap>,
    pub(in crate::index) forward: FastHashMap<u32, i64>,
    /// Serialized size of the bitmaps plus the forward map, kept up to date by `insert` and `remove`.
    pub(in crate::index) bytes: u64,
}

impl Int64Index {
    /// Record `value` for `id`. An id that already holds another value moves.
    pub(in crate::index) fn insert(&mut self, id: u32, value: i64) {
        self.remove(id);
        self.values.entry(value).or_default().insert(id);
        self.forward.insert(id, value);
        self.refresh_bytes();
    }

    /// Remove `id`. Returns true when the id was present.
    pub(in crate::index) fn remove(&mut self, id: u32) -> bool {
        let Some(value) = self.forward.remove(&id) else {
            return false;
        };
        if let Some(bitmap) = self.values.get_mut(&value) {
            bitmap.remove(id);
            if bitmap.is_empty() {
                self.values.remove(&value);
            }
        }
        self.refresh_bytes();
        true
    }

    /// The value that `id` holds, if any.
    pub(in crate::index) fn value_at(&self, id: u32) -> Option<i64> {
        self.forward.get(&id).copied()
    }

    /// The docs whose value is exactly `value`.
    pub(in crate::index) fn exact(&self, value: i64) -> RoaringBitmap {
        self.values.get(&value).cloned().unwrap_or_default()
    }

    /// The docs whose value lies between `low` and `high`.
    pub(in crate::index) fn range(&self, low: Bound<i64>, high: Bound<i64>) -> RoaringBitmap {
        // BTreeMap::range panics on an inverted or equal-excluded pair of bounds.
        if bounds_are_empty(&low, &high) {
            return RoaringBitmap::new();
        }
        let mut result = RoaringBitmap::new();
        for bitmap in self.values.range((low, high)).map(|(_, bitmap)| bitmap) {
            result |= bitmap;
        }
        result
    }

    /// The number of docs whose value lies between `low` and `high`, without building a bitmap.
    pub(in crate::index) fn range_len(&self, low: Bound<i64>, high: Bound<i64>) -> u64 {
        if bounds_are_empty(&low, &high) {
            return 0;
        }
        self.values
            .range((low, high))
            .map(|(_, bitmap)| bitmap.len())
            .sum()
    }

    /// Every `(value, id)` pair in value order. Descending reverses the values, not the ids.
    // used by the writers in child 3 and the filter in child 4 of #406
    #[allow(dead_code)]
    pub(in crate::index) fn sorted(&self, descending: bool) -> Vec<(i64, u32)> {
        let mut out = Vec::new();
        let entries: Box<dyn Iterator<Item = (&i64, &RoaringBitmap)>> = if descending {
            Box::new(self.values.iter().rev())
        } else {
            Box::new(self.values.iter())
        };
        for (value, bitmap) in entries {
            out.extend(bitmap.iter().map(|id| (*value, id)));
        }
        out
    }

    fn refresh_bytes(&mut self) {
        self.bytes = self
            .values
            .values()
            .map(|bitmap| bitmap.serialized_size() as u64)
            .sum::<u64>()
            + (self.forward.len() as u64) * 12;
    }
}

/// True when no value can lie between the two bounds.
// used by the writers in child 3 and the filter in child 4 of #406
#[allow(dead_code)]
fn bounds_are_empty(low: &Bound<i64>, high: &Bound<i64>) -> bool {
    match (low, high) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
        (Bound::Included(a), Bound::Included(b)) => a > b,
        (Bound::Included(a), Bound::Excluded(b))
        | (Bound::Excluded(a), Bound::Included(b))
        | (Bound::Excluded(a), Bound::Excluded(b)) => a >= b,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const P53: i64 = 1 << 53;

    fn ids(bitmap: RoaringBitmap) -> Vec<u32> {
        bitmap.iter().collect()
    }

    #[test]
    fn exact_returns_only_the_ids_of_that_value() {
        let mut index = Int64Index::default();
        index.insert(1, 10);
        index.insert(2, 20);
        index.insert(3, 10);

        assert_eq!(ids(index.exact(10)), vec![1, 3]);
        assert_eq!(ids(index.exact(20)), vec![2]);
        assert!(index.exact(30).is_empty());
    }

    #[test]
    fn exact_separates_the_boundaries_and_two_pow_53() {
        let mut index = Int64Index::default();
        index.insert(1, i64::MIN);
        index.insert(2, i64::MAX);
        index.insert(3, P53 - 1);
        index.insert(4, P53);
        index.insert(5, P53 + 1);

        assert_eq!(ids(index.exact(i64::MIN)), vec![1]);
        assert_eq!(ids(index.exact(i64::MAX)), vec![2]);
        assert_eq!(ids(index.exact(P53 - 1)), vec![3]);
        // An f64 cannot tell 2^53 from 2^53 + 1: this fails if the key is cast to f64.
        assert_eq!(ids(index.exact(P53)), vec![4]);
        assert_eq!(ids(index.exact(P53 + 1)), vec![5]);
    }

    #[test]
    fn range_handles_all_four_bound_kinds() {
        let mut index = Int64Index::default();
        index.insert(1, -10);
        index.insert(2, -1);
        index.insert(3, 0);
        index.insert(4, 1);
        index.insert(5, 10);

        assert_eq!(
            ids(index.range(Bound::Included(-1), Bound::Included(1))),
            vec![2, 3, 4]
        );
        assert_eq!(
            ids(index.range(Bound::Excluded(-1), Bound::Excluded(1))),
            vec![3]
        );
        assert_eq!(
            ids(index.range(Bound::Included(0), Bound::Unbounded)),
            vec![3, 4, 5]
        );
        assert_eq!(
            ids(index.range(Bound::Unbounded, Bound::Excluded(0))),
            vec![1, 2]
        );
        assert_eq!(
            ids(index.range(Bound::Unbounded, Bound::Unbounded)),
            vec![1, 2, 3, 4, 5]
        );
    }

    #[test]
    fn range_with_empty_bounds_returns_empty_and_does_not_panic() {
        let mut index = Int64Index::default();
        index.insert(1, 3);

        assert!(index
            .range(Bound::Included(5), Bound::Included(1))
            .is_empty());
        assert!(index
            .range(Bound::Excluded(3), Bound::Excluded(3))
            .is_empty());
        assert!(index
            .range(Bound::Excluded(3), Bound::Included(3))
            .is_empty());
        assert_eq!(
            ids(index.range(Bound::Included(3), Bound::Included(3))),
            vec![1]
        );
    }

    #[test]
    fn range_and_sorted_are_correct_at_the_boundaries() {
        let mut index = Int64Index::default();
        index.insert(1, i64::MIN);
        index.insert(2, i64::MAX);
        index.insert(3, P53 - 1);
        index.insert(4, P53);
        index.insert(5, P53 + 1);

        assert_eq!(
            ids(index.range(Bound::Included(P53), Bound::Unbounded)),
            vec![2, 4, 5]
        );
        assert_eq!(
            ids(index.range(Bound::Included(P53 + 1), Bound::Included(P53 + 1))),
            vec![5]
        );
        assert_eq!(
            ids(index.range(Bound::Unbounded, Bound::Excluded(P53))),
            vec![1, 3]
        );
        assert_eq!(
            index.sorted(false),
            vec![
                (i64::MIN, 1),
                (P53 - 1, 3),
                (P53, 4),
                (P53 + 1, 5),
                (i64::MAX, 2),
            ]
        );
    }

    #[test]
    fn range_len_counts_docs_without_building_a_bitmap() {
        let mut index = Int64Index::default();
        index.insert(1, 1);
        index.insert(2, 1);
        index.insert(3, 5);

        assert_eq!(index.range_len(Bound::Included(1), Bound::Included(5)), 3);
        assert_eq!(index.range_len(Bound::Excluded(1), Bound::Unbounded), 1);
        assert_eq!(index.range_len(Bound::Included(5), Bound::Included(1)), 0);
    }

    #[test]
    fn sorted_descending_reverses_the_values_not_the_ids() {
        let mut index = Int64Index::default();
        index.insert(1, 5);
        index.insert(2, 7);
        index.insert(3, 5);

        assert_eq!(index.sorted(false), vec![(5, 1), (5, 3), (7, 2)]);
        assert_eq!(index.sorted(true), vec![(7, 2), (5, 1), (5, 3)]);
    }

    #[test]
    fn insert_with_another_value_moves_the_id() {
        let mut index = Int64Index::default();
        index.insert(7, 1);
        index.insert(7, 2);

        assert!(index.exact(1).is_empty());
        assert_eq!(ids(index.exact(2)), vec![7]);
        assert_eq!(index.value_at(7), Some(2));
        assert_eq!(index.values.len(), 1, "the empty key 1 must be gone");
        assert_eq!(index.forward.len(), 1);

        index.insert(7, 2);
        assert_eq!(
            index.exact(2).len(),
            1,
            "the same value twice leaves one entry"
        );
    }

    #[test]
    fn remove_clears_the_id_from_values_and_forward() {
        let mut index = Int64Index::default();
        index.insert(1, 5);
        index.insert(2, 6);

        assert!(index.remove(1));
        assert!(index.exact(5).is_empty());
        assert_eq!(index.value_at(1), None);
        assert!(!index.values.contains_key(&5));
        assert_eq!(index.forward.len(), 1);

        assert!(!index.remove(99));
    }

    #[test]
    fn bytes_follows_the_bitmaps_and_the_forward_map() {
        let mut index = Int64Index::default();
        assert_eq!(index.bytes, 0);

        index.insert(1, 5);
        assert_eq!(index.bytes, index.values[&5].serialized_size() as u64 + 12);

        index.remove(1);
        assert_eq!(index.bytes, 0);
    }
}
