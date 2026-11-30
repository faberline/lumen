use std::collections::BTreeMap;
use std::time::Instant;

use super::{item, parsed, view, wire, View};
use crate::index::application::apply::committed_index_plan::ScalarAction;
use crate::index::application::apply::committed_replace_plan::pass::plan;
use crate::index::application::apply::committed_replace_plan::{
    ParsedValue, ReplaceItemError, ReplaceItemOutcome,
};
use crate::ingest::infrastructure::wal::borrowed_replace_spool::BorrowedReplaceSpoolDoc as ReplaceDocDescriptor;
use crate::ingest::infrastructure::wal::fast_index_scanner::FastIndexScanner;
use crate::shared_kernel::types::document::FieldValue;
use crate::shared_kernel::types::schema::FieldType;

/// `view()` with one field `f` of `kind`, and the old document (id 2) holding only `f`.
fn typed_view(field: &str, kind: FieldType) -> View {
    let mut v = view();
    v.fields.insert(field.into(), kind);
    v.coverage.insert(2, vec![field.into()]);
    v
}

/// One empty-list replace of `f` over an old document that had `f`: it must
/// plan the drop of `f` and nothing else.
fn assert_empty_list_is_omitted(kind: FieldType, value: FieldValue) {
    let raw = wire(vec![item("old", "f", value)]);
    let scan = FastIndexScanner::parse(&raw).unwrap();
    let v = typed_view("f", kind);
    let p = plan(
        &scan,
        &[ReplaceDocDescriptor {
            external_id: "old",
            version: None,
            fields_start: 0,
            fields_end: 1,
        }],
        &parsed(),
        &v,
        Instant::now(),
        |_| Ok(()),
    )
    .unwrap();
    assert!(matches!(
        p.outcomes.as_slice(),
        [ReplaceItemOutcome::Ok {
            fields_written: 0,
            fields_skipped: 0
        }]
    ));
    assert_eq!(p.scalar.actions.len(), 1);
    assert!(matches!(
        &p.scalar.actions[0],
        ScalarAction::Drop { ordinal: usize::MAX, cell, .. } if cell.field == "f" && cell.id == 2
    ));
    assert!(!p
        .scalar
        .actions
        .iter()
        .any(|a| matches!(a, ScalarAction::Apply { .. })));
    assert_eq!(p.scalar.applied, 0);
    assert!(p.final_docs[0].fields.is_empty());
}

#[test]
fn empty_list_replaces_keyword_field_as_omitted() {
    assert_empty_list_is_omitted(FieldType::Keyword, FieldValue::StringList(vec![]));
}

#[test]
fn empty_list_replaces_number_field_as_omitted() {
    assert_empty_list_is_omitted(FieldType::Number, FieldValue::Vector(vec![]));
}

#[test]
fn empty_list_replaces_set_field_as_omitted() {
    assert_empty_list_is_omitted(FieldType::Set, FieldValue::StringList(vec![]));
}

#[test]
fn empty_list_replaces_text_field_as_omitted() {
    assert_empty_list_is_omitted(FieldType::Text, FieldValue::Vector(vec![]));
}

#[test]
fn empty_list_replaces_hash_field_as_omitted() {
    assert_empty_list_is_omitted(FieldType::Hash, FieldValue::StringList(vec![]));
}

#[test]
fn non_empty_values_are_still_planned_as_writes() {
    let cases = [
        (FieldType::Keyword, FieldValue::String("a".into())),
        (FieldType::Number, FieldValue::Number(1.0)),
        (FieldType::Set, FieldValue::StringList(vec!["a".into()])),
        (FieldType::Text, FieldValue::String("a".into())),
    ];
    for (kind, value) in cases {
        let raw = wire(vec![item("old", "f", value)]);
        let scan = FastIndexScanner::parse(&raw).unwrap();
        let v = typed_view("f", kind);
        let p = plan(
            &scan,
            &[ReplaceDocDescriptor {
                external_id: "old",
                version: None,
                fields_start: 0,
                fields_end: 1,
            }],
            &parsed(),
            &v,
            Instant::now(),
            |_| Ok(()),
        )
        .unwrap();
        assert!(
            matches!(
                p.outcomes.as_slice(),
                [ReplaceItemOutcome::Ok {
                    fields_written: 1,
                    ..
                }]
            ),
            "{kind:?}"
        );
        let applies = p
            .scalar
            .actions
            .iter()
            .filter(|a| matches!(a, ScalarAction::Apply { .. }))
            .count();
        assert_eq!(applies, 1, "{kind:?}");
    }
}

#[test]
fn non_empty_hash_is_still_planned_as_a_write() {
    let raw = wire(vec![item(
        "old",
        "f",
        FieldValue::String("00000000".into()),
    )]);
    let scan = FastIndexScanner::parse(&raw).unwrap();
    let v = typed_view("f", FieldType::Hash);
    let parsed = BTreeMap::from([(
        0,
        ParsedValue {
            hash: Some(7),
            checksum: None,
        },
    )]);
    let p = plan(
        &scan,
        &[ReplaceDocDescriptor {
            external_id: "old",
            version: None,
            fields_start: 0,
            fields_end: 1,
        }],
        &parsed,
        &v,
        Instant::now(),
        |_| Ok(()),
    )
    .unwrap();
    assert!(matches!(
        p.outcomes.as_slice(),
        [ReplaceItemOutcome::Ok {
            fields_written: 1,
            ..
        }]
    ));
}

#[test]
fn empty_vector_on_a_vector_field_still_fails_the_dimension_check() {
    let raw = wire(vec![item("old", "vec", FieldValue::Vector(vec![]))]);
    let scan = FastIndexScanner::parse(&raw).unwrap();
    let p = plan(
        &scan,
        &[ReplaceDocDescriptor {
            external_id: "old",
            version: None,
            fields_start: 0,
            fields_end: 1,
        }],
        &parsed(),
        &view(),
        Instant::now(),
        |_| Ok(()),
    )
    .unwrap();
    assert!(matches!(
        p.outcomes.as_slice(),
        [ReplaceItemOutcome::Error {
            error: ReplaceItemError::InvalidVectorDimension {
                expected: 2,
                got: 0,
                ..
            }
        }]
    ));
}

#[test]
fn empty_list_on_an_unknown_field_still_fails() {
    let raw = wire(vec![item("old", "nope", FieldValue::StringList(vec![]))]);
    let scan = FastIndexScanner::parse(&raw).unwrap();
    let p = plan(
        &scan,
        &[ReplaceDocDescriptor {
            external_id: "old",
            version: None,
            fields_start: 0,
            fields_end: 1,
        }],
        &parsed(),
        &view(),
        Instant::now(),
        |_| Ok(()),
    )
    .unwrap();
    assert!(matches!(
        p.outcomes.as_slice(),
        [ReplaceItemOutcome::Error {
            error: ReplaceItemError::UnknownField { .. }
        }]
    ));
}

#[test]
fn empty_list_drops_old_value_but_keeps_sibling_write() {
    let raw = wire(vec![
        item("old", "kw", FieldValue::String("x".into())),
        item("old", "text", FieldValue::StringList(vec![])),
    ]);
    let scan = FastIndexScanner::parse(&raw).unwrap();
    let p = plan(
        &scan,
        &[ReplaceDocDescriptor {
            external_id: "old",
            version: None,
            fields_start: 0,
            fields_end: 2,
        }],
        &parsed(),
        &view(),
        Instant::now(),
        |_| Ok(()),
    )
    .unwrap();
    assert!(matches!(
        p.outcomes.as_slice(),
        [ReplaceItemOutcome::Ok {
            fields_written: 1,
            ..
        }]
    ));
    assert!(p
        .scalar
        .actions
        .iter()
        .any(|a| matches!(a, ScalarAction::Apply { cell, .. } if cell.field == "kw")));
    for field in ["text", "vec"] {
        assert!(p
            .scalar
            .actions
            .iter()
            .any(|a| matches!(a, ScalarAction::Drop { ordinal: usize::MAX, cell, .. } if cell.field == field)));
    }
    assert_eq!(p.final_docs[0].fields.as_slice(), ["kw"]);
}
