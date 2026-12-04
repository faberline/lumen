use super::*;

use crate::ingest::domain::change_record_cost::text_representation::{field_cost, FieldCostError};
use crate::shared_kernel::types::schema::VectorMetric;

fn spec(field_type: FieldType) -> FieldSpec {
    FieldSpec {
        field_type,
        analyzer: None,
        multi: None,
        dim: None,
        metric: None,
        backend: None,
        quantize: None,
        precision: None,
        scale: None,
        facetable: false,
    }
}

fn declare(ctx: &mut TestContext, field: &str, field_spec: FieldSpec) {
    ctx.fields
        .insert(("c".to_owned(), field.to_owned()), field_spec);
}

fn index_entry(items: Vec<IndexItem>) -> RaftLogEntry {
    RaftLogEntry::Index {
        collection_id: "c".into(),
        req: IndexRequest {
            items,
            request_id: None,
        },
    }
}

fn index_item(field: &str, value: FieldValue) -> IndexItem {
    IndexItem {
        external_id: "doc".into(),
        field: field.into(),
        value,
        version: None,
    }
}

/// An index request with a real keyword item, with and without one item of
/// `value` on `f`: the empty list costs exactly what the omitted item costs.
fn assert_empty_index_item_costs_like_omitted(field_spec: FieldSpec, value: FieldValue) {
    let mut ctx = TestContext::default();
    ctx.keyword("c", "tag");
    declare(&mut ctx, "f", field_spec);
    let base = vec![index_item("tag", FieldValue::String("kept".into()))];
    let mut with_empty = base.clone();
    with_empty.push(index_item("f", value));

    let omitted = ready(estimate_record_or_retain(&index_entry(base), &ctx));
    let empty = ready(estimate_record_or_retain(&index_entry(with_empty), &ctx));
    assert!(omitted.active > 0 || omitted.frozen > 0);
    assert_eq!(empty, omitted);
}

#[test]
fn index_empty_list_on_keyword_field_costs_nothing() {
    assert_empty_index_item_costs_like_omitted(
        spec(FieldType::Keyword),
        FieldValue::StringList(vec![]),
    );
}

#[test]
fn index_empty_list_on_number_field_costs_nothing() {
    assert_empty_index_item_costs_like_omitted(spec(FieldType::Number), FieldValue::Vector(vec![]));
}

#[test]
fn index_empty_list_on_set_field_costs_nothing() {
    assert_empty_index_item_costs_like_omitted(
        spec(FieldType::Set),
        FieldValue::StringList(vec![]),
    );
}

#[test]
fn index_empty_list_on_text_field_costs_nothing() {
    let text = FieldSpec {
        analyzer: Some(Analyzer::WhitespaceLower),
        ..spec(FieldType::Text)
    };
    assert_empty_index_item_costs_like_omitted(text, FieldValue::Vector(vec![]));
}

#[test]
fn index_empty_list_on_hash_field_costs_nothing() {
    assert_empty_index_item_costs_like_omitted(
        spec(FieldType::Hash),
        FieldValue::StringList(vec![]),
    );
}

#[test]
fn replace_empty_list_on_keyword_field_costs_like_an_omitted_field() {
    let mut ctx = TestContext::default();
    ctx.keyword("c", "tag");
    declare(&mut ctx, "f", spec(FieldType::Keyword));
    ctx.known.insert(("c".into(), "old".into()));
    ctx.coverage.insert(
        ("c".into(), "old".into()),
        BTreeSet::from(["tag".to_owned(), "f".to_owned()]),
    );
    let kept = || ("tag".to_owned(), FieldValue::String("kept".into()));
    let replace = |fields: BTreeMap<String, FieldValue>| RaftLogEntry::ReplaceDocs {
        collection_id: "c".into(),
        req: ReplaceDocsRequest {
            docs: vec![ReplaceDocItem {
                external_id: "old".into(),
                version: None,
                fields,
            }],
        },
    };
    let with_empty = replace(BTreeMap::from([
        kept(),
        ("f".to_owned(), FieldValue::StringList(vec![])),
    ]));
    let omitted = replace(BTreeMap::from([kept()]));

    let b = ready(estimate_record_or_retain(&omitted, &ctx));
    let a = ready(estimate_record_or_retain(&with_empty, &ctx));
    assert!(b.active > 0 || b.frozen > 0);
    assert_eq!(a, b);
}

#[test]
fn empty_vector_on_a_vector_field_is_still_invalid() {
    let vector = FieldSpec {
        dim: Some(2),
        ..spec(FieldType::Vector)
    };
    let result = field_cost(
        &vector,
        &FieldValue::Vector(vec![]),
        TextRepresentation::Normalized,
        None,
    );
    assert!(matches!(result, Err(FieldCostError::Invalid)));
}

#[test]
fn non_empty_string_list_on_a_keyword_field_is_still_invalid() {
    let result = field_cost(
        &spec(FieldType::Keyword),
        &FieldValue::StringList(vec!["a".into()]),
        TextRepresentation::Normalized,
        None,
    );
    assert!(matches!(result, Err(FieldCostError::Invalid)));
}

#[test]
fn empty_list_on_an_unknown_field_still_takes_the_error_path() {
    let mut ctx = TestContext::default();
    ctx.keyword("c", "tag");
    let unknown = |value: FieldValue| index_entry(vec![index_item("nope", value)]);

    let empty = ready(estimate_record_or_retain(
        &unknown(FieldValue::StringList(vec![])),
        &ctx,
    ));
    let text = ready(estimate_record_or_retain(
        &unknown(FieldValue::String("x".into())),
        &ctx,
    ));
    assert_eq!(empty, text);
}

#[test]
fn change_record_cost_prices_a_number_list_on_a_vector_field() {
    let mut ctx = TestContext::default();
    declare(
        &mut ctx,
        "v",
        FieldSpec {
            dim: Some(4),
            metric: Some(VectorMetric::Cosine),
            ..spec(FieldType::Vector)
        },
    );
    let list = ready(estimate_record_or_retain(
        &index_entry(vec![index_item("v", FieldValue::NumberList(vec![0.5; 4]))]),
        &ctx,
    ));
    let vector = ready(estimate_record_or_retain(
        &index_entry(vec![index_item("v", FieldValue::Vector(vec![0.5; 4]))]),
        &ctx,
    ));
    assert_eq!(list, vector);
    // Negative control: a NumberList of 3 values is priced, but not like the
    // 4-value record (the code gives Ready with dim 3, not Retain).
    let short = ready(estimate_record_or_retain(
        &index_entry(vec![index_item("v", FieldValue::NumberList(vec![0.5; 3]))]),
        &ctx,
    ));
    assert_ne!(short, list);
}
