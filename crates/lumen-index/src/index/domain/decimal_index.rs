//! A decimal field's index: exact scaled i128 keys in key order.

use std::collections::BTreeMap;
use std::ops::Bound;

use roaring::RoaringBitmap;

use crate::index::domain::fast_hash::FastHashMap;

/// A `decimal` field held in memory: each doc's exact scaled `i128` key, and the docs of each key.
#[derive(Debug, Default)]
pub(in crate::index) struct DecimalIndex {
    /// Key to the docs that hold it.
    pub(in crate::index) values: BTreeMap<i128, RoaringBitmap>,
    /// Doc id to its key.
    pub(in crate::index) forward: FastHashMap<u32, i128>,
    /// Serialized size of the bitmaps plus the forward entries, kept up to date by the writers.
    pub(in crate::index) bytes: u64,
}

impl DecimalIndex {
    /// Record `key` for `id`. An id that already holds another key moves.
    pub(in crate::index) fn insert(&mut self, id: u32, key: i128) {
        if let Some(previous) = self.forward.insert(id, key) {
            self.detach(id, previous);
        }
        self.values.entry(key).or_default().insert(id);
        self.refresh_bytes();
    }

    /// Remove `id`. Returns true when the id was present.
    // No caller yet (wired in a later child of #436).
    #[allow(dead_code)]
    pub(in crate::index) fn remove(&mut self, id: u32) -> bool {
        match self.forward.remove(&id) {
            Some(key) => {
                self.detach(id, key);
                self.refresh_bytes();
                true
            }
            None => false,
        }
    }

    /// The key that `id` holds.
    pub(in crate::index) fn key_at(&self, id: u32) -> Option<i128> {
        self.forward.get(&id).copied()
    }

    /// The docs whose key is exactly `key`.
    pub(in crate::index) fn exact(&self, key: i128) -> RoaringBitmap {
        self.values.get(&key).cloned().unwrap_or_default()
    }

    /// The docs whose key lies between `low` and `high`.
    pub(in crate::index) fn range(&self, low: Bound<i128>, high: Bound<i128>) -> RoaringBitmap {
        let mut docs = RoaringBitmap::new();
        if range_is_empty(low, high) {
            return docs;
        }
        for bits in self.values.range((low, high)).map(|(_, bits)| bits) {
            docs |= bits;
        }
        docs
    }

    /// How many docs have a key between `low` and `high`, without building a bitmap.
    pub(in crate::index) fn range_len(&self, low: Bound<i128>, high: Bound<i128>) -> u64 {
        if range_is_empty(low, high) {
            return 0;
        }
        self.values
            .range((low, high))
            .map(|(_, bits)| bits.len())
            .sum()
    }

    /// `(key, id)` pairs in key order. Ids inside one key stay ascending; `descending` reverses the keys only.
    // No caller yet (wired in a later child of #436).
    #[allow(dead_code)]
    pub(in crate::index) fn sorted(&self, descending: bool) -> Vec<(i128, u32)> {
        let mut pairs = Vec::with_capacity(self.forward.len());
        let mut push_key = |key: &i128, bits: &RoaringBitmap| {
            pairs.extend(bits.iter().map(|id| (*key, id)));
        };
        if descending {
            for (key, bits) in self.values.iter().rev() {
                push_key(key, bits);
            }
        } else {
            for (key, bits) in self.values.iter() {
                push_key(key, bits);
            }
        }
        pairs
    }

    /// Take `id` out of the bitmap of `key`, dropping the bitmap when it is empty.
    // No caller yet (wired in a later child of #436).
    #[allow(dead_code)]
    fn detach(&mut self, id: u32, key: i128) {
        if let Some(bits) = self.values.get_mut(&key) {
            bits.remove(id);
            if bits.is_empty() {
                self.values.remove(&key);
            }
        }
    }

    /// Recompute `bytes` from the bitmaps and the forward map.
    // No caller yet (wired in a later child of #436).
    #[allow(dead_code)]
    fn refresh_bytes(&mut self) {
        let bitmaps: u64 = self
            .values
            .values()
            .map(|bits| bits.serialized_size() as u64)
            .sum();
        // A forward entry is a 4-byte id and a 16-byte key.
        self.bytes = bitmaps + self.forward.len() as u64 * 20;
    }
}

/// True when `BTreeMap::range` would panic or yield nothing for these bounds:
/// an inverted range, or two excluded bounds on the same key.
// No caller yet (wired in a later child of #436).
#[allow(dead_code)]
fn range_is_empty(low: Bound<i128>, high: Bound<i128>) -> bool {
    let (a, b) = match (low, high) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => return false,
        (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) => {
            (a, b)
        }
    };
    if a != b {
        return a > b;
    }
    matches!((low, high), (Bound::Excluded(_), Bound::Excluded(_)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::domain::decimal::parse_decimal;

    fn ids(bitmap: &RoaringBitmap) -> Vec<u32> {
        bitmap.iter().collect()
    }

    #[test]
    fn exact_returns_only_the_ids_of_that_key() {
        let mut index = DecimalIndex::default();
        index.insert(1, 100);
        index.insert(2, 200);
        index.insert(3, 100);

        assert_eq!(ids(&index.exact(100)), vec![1, 3]);
        assert_eq!(ids(&index.exact(200)), vec![2]);
        assert!(index.exact(300).is_empty());
    }

    #[test]
    fn range_honours_all_four_bound_kinds() {
        let mut index = DecimalIndex::default();
        index.insert(1, 10);
        index.insert(2, 20);
        index.insert(3, 30);

        assert_eq!(
            ids(&index.range(Bound::Included(10), Bound::Included(30))),
            vec![1, 2, 3]
        );
        assert_eq!(
            ids(&index.range(Bound::Excluded(10), Bound::Included(30))),
            vec![2, 3]
        );
        assert_eq!(
            ids(&index.range(Bound::Included(10), Bound::Excluded(30))),
            vec![1, 2]
        );
        assert_eq!(
            ids(&index.range(Bound::Excluded(10), Bound::Excluded(30))),
            vec![2]
        );
        assert_eq!(
            ids(&index.range(Bound::Unbounded, Bound::Unbounded)),
            vec![1, 2, 3]
        );
        assert!(
            index
                .range(Bound::Included(30), Bound::Included(10))
                .is_empty(),
            "an inverted range is empty and does not panic"
        );
    }

    #[test]
    fn sorted_orders_by_key_then_id_and_descending_reverses_keys_only() {
        let mut index = DecimalIndex::default();
        index.insert(5, 7);
        index.insert(2, 7);
        index.insert(9, 3);

        assert_eq!(index.sorted(false), vec![(3, 9), (7, 2), (7, 5)]);
        assert_eq!(index.sorted(true), vec![(7, 2), (7, 5), (3, 9)]);
    }

    #[test]
    fn negative_scaled_key_sorts_before_positive() {
        let negative = parse_decimal("-1.5", 10, 2).unwrap();
        let positive = parse_decimal("1.25", 10, 2).unwrap();
        assert_eq!(negative, -150);
        assert_eq!(positive, 125);

        let mut index = DecimalIndex::default();
        index.insert(1, positive);
        index.insert(2, negative);

        assert_eq!(index.sorted(false), vec![(-150, 2), (125, 1)]);
    }

    #[test]
    fn thirty_eight_digit_keys_are_compared_without_loss() {
        let high: i128 = 99999999999999999999999999999999999999;
        let neighbour: i128 = 99999999999999999999999999999999999998;

        let mut index = DecimalIndex::default();
        index.insert(1, high);
        index.insert(2, neighbour);

        assert_eq!(ids(&index.exact(high)), vec![1]);
        assert_eq!(ids(&index.exact(neighbour)), vec![2]);
        assert_eq!(index.sorted(false), vec![(neighbour, 2), (high, 1)]);
    }

    #[test]
    fn insert_with_another_key_moves_the_id() {
        let mut index = DecimalIndex::default();
        index.insert(7, 1);
        index.insert(7, 2);

        assert!(index.exact(1).is_empty());
        assert_eq!(ids(&index.exact(2)), vec![7]);
        assert_eq!(index.key_at(7), Some(2));
        assert!(
            !index.values.contains_key(&1),
            "the old key's empty bitmap is dropped"
        );
    }

    #[test]
    fn remove_clears_values_and_forward() {
        let mut index = DecimalIndex::default();
        index.insert(7, 42);

        assert!(index.remove(7));
        assert!(index.values.is_empty());
        assert!(index.forward.is_empty());
        assert_eq!(index.key_at(7), None);
        assert!(!index.remove(99), "an id never inserted is not removed");
    }

    #[test]
    fn bytes_follows_the_stored_bitmaps() {
        let mut index = DecimalIndex::default();
        assert_eq!(index.bytes, 0);

        index.insert(1, 5);
        assert!(index.bytes > 0);

        index.remove(1);
        assert_eq!(index.bytes, 0);
    }

    #[test]
    fn range_len_counts_docs_without_building_a_bitmap() {
        let mut index = DecimalIndex::default();
        index.insert(1, 1);
        index.insert(2, 1);
        index.insert(3, 5);

        assert_eq!(index.range_len(Bound::Included(1), Bound::Included(5)), 3);
        assert_eq!(index.range_len(Bound::Excluded(1), Bound::Unbounded), 1);
        assert_eq!(
            index.range_len(Bound::Included(5), Bound::Included(1)),
            0,
            "an inverted range counts nothing"
        );
    }
}
