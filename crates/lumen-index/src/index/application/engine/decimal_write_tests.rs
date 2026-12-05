//! A `decimal` field written through the owned `/index` path, the replace path and the
//! delete path: each value is stored as its exact scaled `i128` key in `DecimalIndex`.

use std::collections::BTreeMap;

use crate::index::application::engine::tests::item;
use crate::index::application::engine::Engine;
use crate::index::domain::decimal::DecimalError;
use crate::index::domain::field_index::FieldIndex;
use crate::index::domain::sortable_f64::SortableF64;
use crate::shared_kernel::types::document::{
    FieldValue, IndexItem, IndexRequest, ReplaceDocItem, ReplaceDocResult, ReplaceDocsRequest,
};
use crate::shared_kernel::types::schema::CreateCollectionRequest;

/// A collection `c`: `p` is a decimal of scale 2, `w` a decimal of 38 digits, `m` a legacy
/// number and `k` a keyword.
fn engine() -> Engine {
    let e = Engine::new();
    e.create_collection(
        "c",
        CreateCollectionRequest {
            fields: serde_json::from_value(serde_json::json!({
                "p": {"type": "decimal", "precision": 10, "scale": 2},
                "w": {"type": "decimal", "precision": 38, "scale": 2},
                "m": {"type": "number"},
                "k": {"type": "keyword"}
            }))
            .unwrap(),
        },
    )
    .unwrap();
    e
}

fn s(text: &str) -> FieldValue {
    FieldValue::String(text.into())
}

fn write(e: &Engine, items: Vec<IndexItem>) -> anyhow::Result<()> {
    e.index(
        "c",
        IndexRequest {
            items,
            request_id: None,
        },
    )
    .map(|_| ())
}

/// Replaces the doc `eid` with exactly `fields` and returns its result.
fn replace(e: &Engine, eid: &str, fields: &[(&str, FieldValue)]) -> ReplaceDocResult {
    let docs = vec![ReplaceDocItem {
        external_id: eid.into(),
        version: None,
        fields: fields
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect::<BTreeMap<_, _>>(),
    }];
    e.replace_docs("c", ReplaceDocsRequest { docs })
        .unwrap()
        .results
        .into_iter()
        .next()
        .unwrap()
}

/// The stored key of the doc `eid` on the decimal field `field`, or `None` when it holds none.
fn key_at(e: &Engine, field: &str, eid: &str) -> Option<i128> {
    let state = e.state.read().unwrap();
    let coll = &state.collections["c"];
    let id = coll.interner.id(eid)?;
    match coll.fields.get(field) {
        Some(FieldIndex::Decimal { index, .. }) => index.key_at(id),
        _ => panic!("`{field}` is not a decimal field"),
    }
}

/// How many docs hold `key` on the decimal field `field`.
fn docs_with_key(e: &Engine, field: &str, key: i128) -> u64 {
    let state = e.state.read().unwrap();
    let coll = &state.collections["c"];
    match coll.fields.get(field) {
        Some(FieldIndex::Decimal { index, .. }) => index.exact(key).len(),
        _ => panic!("`{field}` is not a decimal field"),
    }
}

/// Whether the decimal field `field` holds no value at all.
fn decimal_is_empty(e: &Engine, field: &str) -> bool {
    let state = e.state.read().unwrap();
    let coll = &state.collections["c"];
    match coll.fields.get(field) {
        Some(FieldIndex::Decimal { index, .. }) => index.values.is_empty(),
        _ => panic!("`{field}` is not a decimal field"),
    }
}

/// The stored value of the legacy `number` field `m` of the doc `eid`.
fn number_at(e: &Engine, eid: &str) -> Option<f64> {
    let state = e.state.read().unwrap();
    let coll = &state.collections["c"];
    let id = coll.interner.id(eid)?;
    match coll.fields.get("m") {
        Some(FieldIndex::Number(n)) => n.number_at(id).map(SortableF64::to_f64),
        _ => panic!("`m` is not a number field"),
    }
}

/// Test 1: a decimal string is stored as its scaled key, negative values included.
#[test]
fn owned_index_stores_a_decimal_as_its_scaled_key() {
    let e = engine();
    write(
        &e,
        vec![item("d", "p", s("12.34")), item("n", "p", s("-0.5"))],
    )
    .unwrap();
    assert_eq!(key_at(&e, "p", "d"), Some(1234));
    assert_eq!(key_at(&e, "p", "n"), Some(-50));
}

/// Test 2: a 38-digit value is stored exactly.
#[test]
fn owned_index_stores_a_38_digit_value_exactly() {
    let e = engine();
    write(
        &e,
        vec![item("d", "w", s("123456789012345678901234567890123456.78"))],
    )
    .unwrap();
    assert_eq!(
        key_at(&e, "w", "d"),
        Some(12345678901234567890123456789012345678)
    );
}

/// Test 3: writing a new value moves the doc to its new key.
#[test]
fn owned_index_again_moves_the_doc_to_the_new_key() {
    let e = engine();
    write(&e, vec![item("d", "p", s("5.00"))]).unwrap();
    write(&e, vec![item("d", "p", s("6.50"))]).unwrap();
    assert_eq!(key_at(&e, "p", "d"), Some(650));
    assert_eq!(docs_with_key(&e, "p", 500), 0);
}

/// Test 4: a replace writes, moves and drops the value.
#[test]
fn replace_writes_moves_and_drops_the_value() {
    let e = engine();
    replace(&e, "d", &[("p", s("5.00"))]);
    assert_eq!(key_at(&e, "p", "d"), Some(500));

    replace(&e, "d", &[("p", s("6.50"))]);
    assert_eq!(key_at(&e, "p", "d"), Some(650));
    assert_eq!(docs_with_key(&e, "p", 500), 0);

    replace(&e, "d", &[("k", s("x"))]);
    assert_eq!(key_at(&e, "p", "d"), None);
}

/// Test 5: a delete of the doc clears its value.
#[test]
fn delete_clears_the_value() {
    let e = engine();
    write(&e, vec![item("d", "p", s("12.34")), item("d", "k", s("x"))]).unwrap();
    e.delete_inner("c", "d", None, None).unwrap();
    assert_eq!(key_at(&e, "p", "d"), None);
    assert!(decimal_is_empty(&e, "p"));
}

/// Test 5, second case: a delete of the one field clears its value.
#[test]
fn delete_of_one_field_clears_the_value() {
    let e = engine();
    write(&e, vec![item("d", "p", s("12.34")), item("d", "k", s("x"))]).unwrap();
    e.delete_inner("c", "d", Some("p"), None).unwrap();
    assert_eq!(key_at(&e, "p", "d"), None);
    assert!(decimal_is_empty(&e, "p"));
}

/// Test 6 (negative control): a value over the scale or the precision is refused and
/// nothing is stored.
#[test]
fn a_value_over_scale_or_precision_is_refused_and_nothing_is_stored() {
    let e = engine();

    let too_many_digits = e
        .index(
            "c",
            IndexRequest {
                items: vec![item("d", "p", s("1.234"))],
                request_id: None,
            },
        )
        .unwrap_err();
    assert!(matches!(
        too_many_digits.downcast_ref::<DecimalError>(),
        Some(DecimalError::TooManyFractionDigits { .. })
    ));

    let overflow = e
        .index(
            "c",
            IndexRequest {
                items: vec![item("d", "p", s("123456789.12"))],
                request_id: None,
            },
        )
        .unwrap_err();
    assert!(matches!(
        overflow.downcast_ref::<DecimalError>(),
        Some(DecimalError::PrecisionOverflow { .. })
    ));
    assert_eq!(key_at(&e, "p", "d"), None);

    let result = replace(&e, "d", &[("p", s("1.234"))]);
    assert!(matches!(
        result,
        ReplaceDocResult::Error { ref code, .. } if code == "type_mismatch"
    ));
    assert_eq!(key_at(&e, "p", "d"), None);
}

/// Test 7: a number or an integer is refused on a decimal field.
#[test]
fn a_number_or_an_integer_on_a_decimal_field_is_refused() {
    let e = engine();
    for value in [FieldValue::Number(1.5), FieldValue::Int64(7)] {
        let err = e
            .index(
                "c",
                IndexRequest {
                    items: vec![item("d", "p", value)],
                    request_id: None,
                },
            )
            .unwrap_err();
        assert!(matches!(
            err.downcast_ref::<DecimalError>(),
            Some(DecimalError::NotAString(_))
        ));
        assert_eq!(key_at(&e, "p", "d"), None);
    }
}

/// Test 8: a replace with an equal value keeps the stored key (the unchanged-value path).
#[test]
fn replace_with_an_equal_value_changes_nothing() {
    let e = engine();
    replace(&e, "d", &[("p", s("5.00"))]);
    replace(&e, "d", &[("p", s("5.00"))]);
    assert_eq!(key_at(&e, "p", "d"), Some(500));
}

/// Test 9 (negative control): the legacy `number` field still stores its float.
#[test]
fn legacy_number_field_is_unchanged() {
    let e = engine();
    write(&e, vec![item("d", "m", FieldValue::Number(2.5))]).unwrap();
    assert_eq!(number_at(&e, "d"), Some(2.5));
}
