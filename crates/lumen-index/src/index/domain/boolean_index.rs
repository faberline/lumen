//! A boolean field's index: the exact postings of the values true and false.

use roaring::RoaringBitmap;

/// A `boolean` field: the docs whose value is `true` and the docs whose value is `false`.
/// A doc is in at most one of the two bitmaps.
#[derive(Debug, Default)]
pub(in crate::index) struct BooleanIndex {
    pub(in crate::index) true_docs: RoaringBitmap,
    pub(in crate::index) false_docs: RoaringBitmap,
    /// Serialized size of both bitmaps, kept up to date by `insert` and `remove`.
    pub(in crate::index) bytes: u64,
}

impl BooleanIndex {
    /// Record `value` for `id`. An id that already holds the other value moves.
    // No value writer yet (apply and replace are out of scope for #617).
    #[allow(dead_code)]
    pub(in crate::index) fn insert(&mut self, id: u32, value: bool) {
        let (set, other) = if value {
            (&mut self.true_docs, &mut self.false_docs)
        } else {
            (&mut self.false_docs, &mut self.true_docs)
        };
        other.remove(id);
        set.insert(id);
        self.refresh_bytes();
    }

    /// Remove `id` from both values. Returns true when the id was present.
    pub(in crate::index) fn remove(&mut self, id: u32) -> bool {
        let was_true = self.true_docs.remove(id);
        let was_false = self.false_docs.remove(id);
        self.refresh_bytes();
        was_true || was_false
    }

    /// The docs whose value is exactly `value`.
    // used by the filter in #619
    #[allow(dead_code)]
    pub(in crate::index) fn exact(&self, value: bool) -> &RoaringBitmap {
        if value {
            &self.true_docs
        } else {
            &self.false_docs
        }
    }

    fn refresh_bytes(&mut self) {
        self.bytes = (self.true_docs.serialized_size() + self.false_docs.serialized_size()) as u64;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_returns_only_the_ids_of_that_value() {
        let mut index = BooleanIndex::default();
        index.insert(1, true);
        index.insert(2, false);
        index.insert(3, true);
        index.insert(4, false);

        assert_eq!(
            index.exact(true).iter().collect::<Vec<u32>>(),
            vec![1, 3],
            "exact(true) must not return the ids of false"
        );
        assert_eq!(
            index.exact(false).iter().collect::<Vec<u32>>(),
            vec![2, 4],
            "exact(false) must not return the ids of true"
        );
    }

    #[test]
    fn insert_with_the_other_value_moves_the_id() {
        let mut index = BooleanIndex::default();
        index.insert(7, true);
        index.insert(7, false);

        assert!(!index.exact(true).contains(7));
        assert!(index.exact(false).contains(7));

        index.insert(7, false);
        assert_eq!(index.exact(false).len(), 1);
    }

    #[test]
    fn remove_clears_the_id_from_both_values() {
        let mut index = BooleanIndex::default();
        index.insert(1, true);
        index.insert(2, false);

        assert!(index.remove(1));
        assert!(!index.exact(true).contains(1));
        assert!(index.remove(2));
        assert!(!index.exact(false).contains(2));
        assert!(!index.remove(99), "an id never inserted is not removed");

        assert!(index.exact(true).is_empty());
        assert!(index.exact(false).is_empty());
    }

    #[test]
    fn bytes_follows_the_serialized_size() {
        let mut index = BooleanIndex::default();
        index.insert(1, true);
        assert_eq!(
            index.bytes,
            (index.true_docs.serialized_size() + index.false_docs.serialized_size()) as u64
        );
        assert!(index.bytes > 0);

        index.remove(1);
        assert_eq!(
            index.bytes,
            (index.true_docs.serialized_size() + index.false_docs.serialized_size()) as u64
        );
    }

    #[test]
    fn default_index_is_empty() {
        let index = BooleanIndex::default();
        assert!(index.exact(true).is_empty());
        assert!(index.exact(false).is_empty());
        assert_eq!(index.bytes, 0);
    }
}
