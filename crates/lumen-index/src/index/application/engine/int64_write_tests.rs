//! Writes of an `int64` field: the owned `/index` path and `docs:replace` store the value
//! exactly as `i64` in `Int64Index`, a replace moves it, and a delete clears it. A value that
//! is not an exact integer is refused and nothing is stored. The legacy `number` field is
//! unchanged.

use std::collections::BTreeMap;

use roaring::RoaringBitmap;

use crate::index::application::engine::tests::item;
use crate::index::application::engine::Engine;
use crate::index::domain::field_index::FieldIndex;
use crate::index::domain::sortable_f64::SortableF64;
use crate::shared_kernel::types::document::{
    FieldValue, IndexRequest, ReplaceDocItem, ReplaceDocResult, ReplaceDocsRequest,
};
use crate::shared_kernel::types::schema::CreateCollectionRequest;

const TWO_POW_53: i64 = 9007199254740992;

/// A collection `c`: `n` is `int64`, `m` is the legacy `number`, `k` is a keyword.
fn schema() -> CreateCollectionRequest {
    CreateCollectionRequest {
        fields: serde_json::from_value(serde_json::json!({
            "n": {"type": "int64"},
            "m": {"type": "number"},
            "k": {"type": "keyword"},
        }))
        .unwrap(),
    }
}

fn new_engine() -> Engine {
    let e = Engine::new();
    e.create_collection("c", schema()).unwrap();
    e
}

/// The engine id of the external id `eid` in `c`.
fn id_of(e: &Engine, eid: &str) -> u32 {
    e.state.read().unwrap().collections["c"]
        .interner
        .id(eid)
        .unwrap()
}

/// The value that `eid` holds in the `int64` field `n`, if any.
fn n_at(e: &Engine, eid: &str) -> Option<i64> {
    let id = id_of(e, eid);
    let state = e.state.read().unwrap();
    match &state.collections["c"].fields["n"] {
        FieldIndex::Int64(i) => i.value_at(id),
        _ => unreachable!("n is an int64 field"),
    }
}

/// The docs whose `n` is exactly `value`.
fn exact(e: &Engine, value: i64) -> RoaringBitmap {
    let state = e.state.read().unwrap();
    match &state.collections["c"].fields["n"] {
        FieldIndex::Int64(i) => i.exact(value),
        _ => unreachable!("n is an int64 field"),
    }
}

/// True when the `int64` field `n` holds no value at all.
fn n_is_empty(e: &Engine) -> bool {
    let state = e.state.read().unwrap();
    match &state.collections["c"].fields["n"] {
        FieldIndex::Int64(i) => i.values.is_empty(),
        _ => unreachable!("n is an int64 field"),
    }
}

/// The value of the legacy `number` field `m` for `eid`, as `f64`.
fn m_at(e: &Engine, eid: &str) -> Option<f64> {
    let id = id_of(e, eid);
    let state = e.state.read().unwrap();
    match &state.collections["c"].fields["m"] {
        FieldIndex::Number(m) => m.number_at(id).map(SortableF64::to_f64),
        _ => unreachable!("m is a number field"),
    }
}

/// Replaces the document `d` with `fields` and returns the per-item results.
fn replace_d(e: &Engine, fields: BTreeMap<String, FieldValue>) -> Vec<ReplaceDocResult> {
    e.replace_docs(
        "c",
        ReplaceDocsRequest {
            docs: vec![ReplaceDocItem {
                external_id: "d".into(),
                version: None,
                fields,
            }],
        },
    )
    .unwrap()
    .results
}

fn one_field(name: &str, value: FieldValue) -> BTreeMap<String, FieldValue> {
    BTreeMap::from([(name.to_string(), value)])
}

fn index_one(e: &Engine, eid: &str, field: &str, value: FieldValue) -> anyhow::Result<()> {
    e.index(
        "c",
        IndexRequest {
            items: vec![item(eid, field, value)],
            request_id: None,
        },
    )
    .map(|_| ())
}

#[test]
fn owned_index_stores_an_int64_value() {
    let e = new_engine();
    index_one(&e, "d", "n", FieldValue::Int64(7)).unwrap();
    assert_eq!(n_at(&e, "d"), Some(7));
}

#[test]
fn owned_index_keeps_the_exact_boundaries() {
    let e = new_engine();
    index_one(&e, "a", "n", FieldValue::Int64(i64::MIN)).unwrap();
    index_one(&e, "b", "n", FieldValue::Int64(i64::MAX)).unwrap();
    index_one(&e, "c", "n", FieldValue::Int64(TWO_POW_53 + 1)).unwrap();
    index_one(&e, "d", "n", FieldValue::Int64(TWO_POW_53)).unwrap();
    assert_eq!(n_at(&e, "a"), Some(i64::MIN));
    assert_eq!(n_at(&e, "b"), Some(i64::MAX));
    assert_eq!(n_at(&e, "c"), Some(TWO_POW_53 + 1));
    assert_eq!(n_at(&e, "d"), Some(TWO_POW_53));
    // 2^53 and 2^53 + 1 are different keys.
    assert_eq!(
        exact(&e, TWO_POW_53),
        RoaringBitmap::from_iter([id_of(&e, "d")])
    );
    assert_eq!(
        exact(&e, TWO_POW_53 + 1),
        RoaringBitmap::from_iter([id_of(&e, "c")])
    );
}

#[test]
fn owned_index_again_moves_the_doc() {
    let e = new_engine();
    index_one(&e, "d", "n", FieldValue::Int64(7)).unwrap();
    index_one(&e, "d", "n", FieldValue::Int64(9)).unwrap();
    assert_eq!(n_at(&e, "d"), Some(9));
    assert!(exact(&e, 7).is_empty());
}

#[test]
fn owned_index_stores_an_integral_number_as_int64() {
    let e = new_engine();
    index_one(&e, "d", "n", FieldValue::Number(5.0)).unwrap();
    assert_eq!(n_at(&e, "d"), Some(5));
    index_one(&e, "e", "n", FieldValue::Number(TWO_POW_53 as f64)).unwrap();
    assert_eq!(n_at(&e, "e"), Some(TWO_POW_53));
}

#[test]
fn replace_writes_moves_and_drops_the_value() {
    let e = new_engine();
    replace_d(&e, one_field("n", FieldValue::Int64(5)));
    assert_eq!(n_at(&e, "d"), Some(5));

    replace_d(&e, one_field("n", FieldValue::Int64(6)));
    assert_eq!(n_at(&e, "d"), Some(6));
    assert!(exact(&e, 5).is_empty());

    let results = replace_d(&e, one_field("k", FieldValue::String("x".into())));
    assert!(
        matches!(results[0], ReplaceDocResult::Ok { .. }),
        "{results:?}"
    );
    assert_eq!(n_at(&e, "d"), None);
}

#[test]
fn delete_clears_the_value() {
    let e = new_engine();
    let fields = BTreeMap::from([
        ("n".to_string(), FieldValue::Int64(7)),
        ("k".to_string(), FieldValue::String("x".into())),
    ]);
    replace_d(&e, fields);
    assert_eq!(n_at(&e, "d"), Some(7));
    e.delete_inner("c", "d", None, None).unwrap();
    assert_eq!(n_at(&e, "d"), None);
    assert!(n_is_empty(&e));
}

#[test]
fn delete_of_one_field_clears_the_value() {
    let e = new_engine();
    index_one(&e, "d", "n", FieldValue::Int64(7)).unwrap();
    index_one(&e, "d", "k", FieldValue::String("x".into())).unwrap();
    assert_eq!(n_at(&e, "d"), Some(7));
    e.delete_inner("c", "d", Some("n"), None).unwrap();
    assert_eq!(n_at(&e, "d"), None);
}

#[test]
fn a_fraction_is_refused_and_nothing_is_stored() {
    let e = new_engine();
    // Negative control: a fraction and an integral number past 2^53 both fail.
    assert!(index_one(&e, "d", "n", FieldValue::Number(1.5)).is_err());
    assert_eq!(n_at(&e, "d"), None);
    assert!(index_one(&e, "d", "n", FieldValue::Number(9007199254740994.0)).is_err());
    assert_eq!(n_at(&e, "d"), None);

    let results = replace_d(&e, one_field("n", FieldValue::Number(1.5)));
    match &results[0] {
        ReplaceDocResult::Error { code, .. } => assert_eq!(code, "type_mismatch"),
        other => panic!("expected a type_mismatch error, got {other:?}"),
    }
    assert_eq!(n_at(&e, "d"), None);
}

#[test]
fn legacy_number_field_stores_an_int64_as_its_f64_value() {
    let e = new_engine();
    index_one(&e, "d", "m", FieldValue::Int64(7)).unwrap();
    assert_eq!(m_at(&e, "d"), Some(7.0));
}

#[test]
fn a_string_on_an_int64_field_is_a_type_mismatch() {
    let e = new_engine();
    assert!(index_one(&e, "d", "n", FieldValue::String("1".into())).is_err());
    assert_eq!(n_at(&e, "d"), None);
}
