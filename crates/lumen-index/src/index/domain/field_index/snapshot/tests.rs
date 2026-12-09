//! A field's snapshot after a seal: a hash field keeps its sealed base values.

use crate::index::domain::field_index::FieldIndex;
use crate::index::domain::hash_index::HashIndex;
use crate::index::domain::interner::Interner;
use crate::index::infrastructure::snapshot_v1::FieldIndexSnapshot;

#[test]
fn hash_snapshot_keeps_sealed_base_values() {
    let dir = tempfile::tempdir().unwrap();
    let mut interner = Interner::default();
    let id = interner.intern("document");
    let mut hash = HashIndex::default();
    hash.forward.insert(id, 42);
    let mut field = FieldIndex::Hash(hash);
    field
        .seal_to_segment("sig", dir.path(), 1, 7, &|_| true)
        .unwrap();
    let FieldIndexSnapshot::Hash { forward, .. } = field.to_snapshot(&interner, &[id]).unwrap()
    else {
        panic!("hash snapshot")
    };
    assert_eq!(
        forward.get("document"),
        Some(&42),
        "sealed hash value missing from backup"
    );
}

/// 2^53 + 1: not exact in `f64`, so a lossy path would change it.
const V3: i64 = 9_007_199_254_740_993;

#[test]
fn int64_snapshot_restores_the_same_values() {
    use crate::index::domain::int64_index::Int64Index;

    let mut interner = Interner::default();
    let ida = interner.intern("a");
    let idb = interner.intern("b");
    let idc = interner.intern("c");
    let mut index = Int64Index::default();
    index.insert(ida, i64::MIN);
    index.insert(idb, i64::MAX);
    index.insert(idc, V3);
    let field = FieldIndex::Int64(index);

    let FieldIndexSnapshot::Int64 { forward, bytes } =
        field.to_snapshot(&interner, &[ida, idb, idc]).unwrap()
    else {
        panic!("int64 snapshot")
    };
    assert_eq!(forward.get("a"), Some(&i64::MIN));
    assert_eq!(forward.get("b"), Some(&i64::MAX));
    assert_eq!(forward.get("c"), Some(&V3));

    let mut fresh = Interner::default();
    let restored =
        FieldIndex::from_snapshot(FieldIndexSnapshot::Int64 { forward, bytes }, &mut fresh)
            .unwrap();
    let FieldIndex::Int64(restored) = restored else {
        panic!("restored as an int64 index")
    };
    let ra = fresh.intern("a");
    let rb = fresh.intern("b");
    let rc = fresh.intern("c");
    assert_eq!(restored.value_at(ra), Some(i64::MIN));
    assert_eq!(restored.value_at(rb), Some(i64::MAX));
    assert_eq!(restored.value_at(rc), Some(V3));
}
