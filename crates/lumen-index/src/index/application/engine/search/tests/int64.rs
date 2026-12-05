//! Search on an `int64` field: exact term, terms, range and sort on `i64` values,
//! at the boundaries and at 2^53 + 1, which an `f64` cannot tell from 2^53.
//! The legacy `number` field keeps its behavior.

use crate::index::application::engine::tests::item;
use crate::index::application::engine::Engine;
use crate::index::domain::storage_error::StorageError;
use crate::shared_kernel::types::document::{FieldValue, IndexRequest};
use crate::shared_kernel::types::query::{
    QueryNode, RangeBound, RangeQuery, SortMissing, SortOrder, SortSpec, TermQuery, TermsQuery,
};
use crate::shared_kernel::types::schema::CreateCollectionRequest;
use crate::shared_kernel::types::search::{SearchRequest, SearchResponse, TrackTotal};

/// A collection `c`: `n` is `int64`, `m` is the legacy `number`, `k` is a keyword.
fn new_engine() -> Engine {
    let e = Engine::new();
    e.create_collection(
        "c",
        CreateCollectionRequest {
            fields: serde_json::from_value(serde_json::json!({
                "n": {"type": "int64"},
                "m": {"type": "number"},
                "k": {"type": "keyword"},
            }))
            .unwrap(),
        },
    )
    .unwrap();
    e
}

fn write(e: &Engine, coll: &str, items: Vec<crate::shared_kernel::types::document::IndexItem>) {
    e.index(
        coll,
        IndexRequest {
            items,
            request_id: None,
        },
    )
    .unwrap();
}

/// The docs `a`, `b`, `c`, `d`, `e2`, `z` of `c`, each one value of the `int64` field `n`.
fn loaded() -> Engine {
    let e = new_engine();
    write(
        &e,
        "c",
        vec![
            item("a", "n", FieldValue::Int64(i64::MIN)),
            item("b", "n", FieldValue::Number(9007199254740991.0)),
            item("c", "n", FieldValue::Number(9007199254740992.0)),
            item("d", "n", FieldValue::Int64(9007199254740993)),
            item("e2", "n", FieldValue::Int64(i64::MAX)),
            item("z", "n", FieldValue::Number(-1.0)),
        ],
    );
    e
}

fn search(
    e: &Engine,
    coll: &str,
    query: Option<QueryNode>,
    sort: Option<Vec<SortSpec>>,
    limit: u32,
    cursor: Option<String>,
) -> anyhow::Result<SearchResponse> {
    e.search(
        coll,
        SearchRequest {
            query,
            limit,
            offset: 0,
            cursor,
            routing_key: None,
            sort,
            track_total: TrackTotal::Exact,
            collapse: None,
            scoring: None,
            filter: None,
        },
    )
}

fn eids(resp: &SearchResponse) -> Vec<String> {
    resp.hits.iter().map(|h| h.external_id.clone()).collect()
}

/// The external ids of the query, sorted, for a set result.
fn set_of(e: &Engine, query: QueryNode) -> Vec<String> {
    let mut out = eids(&search(e, "c", Some(query), None, 20, None).unwrap());
    out.sort();
    out
}

fn exists(field: &str) -> QueryNode {
    QueryNode::Exists(crate::shared_kernel::types::query::ExistsQuery {
        field: field.into(),
    })
}

fn sort_n(order: SortOrder) -> Option<Vec<SortSpec>> {
    Some(vec![SortSpec {
        field: "n".into(),
        order,
        missing: SortMissing::Exclude,
    }])
}

fn range(
    field: &str,
    gt: Option<RangeBound>,
    gte: Option<RangeBound>,
    lt: Option<RangeBound>,
    lte: Option<RangeBound>,
) -> QueryNode {
    QueryNode::Range(RangeQuery {
        field: field.into(),
        gt,
        gte,
        lt,
        lte,
    })
}

fn term(field: &str, value: FieldValue) -> QueryNode {
    QueryNode::Term(TermQuery {
        field: field.into(),
        value,
    })
}

fn names(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|s| s.to_string()).collect()
}

#[test]
fn exact_term_separates_two_pow_53_from_its_neighbours() {
    let e = loaded();
    assert_eq!(
        set_of(&e, term("n", FieldValue::Int64(9007199254740993))),
        names(&["d"])
    );
    // A Number of 2^53 must return c and must NOT return d: this fails if the key is cast to f64.
    assert_eq!(
        set_of(&e, term("n", FieldValue::Number(9007199254740992.0))),
        names(&["c"])
    );
    assert_eq!(
        set_of(&e, term("n", FieldValue::Int64(i64::MIN))),
        names(&["a"])
    );
    assert_eq!(
        set_of(&e, term("n", FieldValue::Int64(i64::MAX))),
        names(&["e2"])
    );
    assert_eq!(
        set_of(&e, term("n", FieldValue::Number(9007199254740991.0))),
        names(&["b"])
    );
}

#[test]
fn terms_unions_exact_values() {
    let e = loaded();
    let query = QueryNode::Terms(TermsQuery {
        field: "n".into(),
        values: vec![
            FieldValue::Int64(i64::MIN),
            FieldValue::Int64(i64::MAX),
            FieldValue::Number(-1.0),
            FieldValue::Number(7.5),
        ],
    });
    assert_eq!(set_of(&e, query), names(&["a", "e2", "z"]));
}

#[test]
fn range_is_exact_at_the_boundaries() {
    let e = loaded();
    let p53 = || Some(RangeBound::Number(9007199254740992.0));
    // gt 2^53 excludes c and includes d: 2^53 + 1 is not 2^53.
    assert_eq!(
        set_of(&e, range("n", p53(), None, None, None)),
        names(&["d", "e2"])
    );
    assert_eq!(
        set_of(&e, range("n", None, p53(), None, None)),
        names(&["c", "d", "e2"])
    );
    assert_eq!(
        set_of(&e, range("n", None, None, None, p53())),
        names(&["a", "b", "c", "z"])
    );
    assert_eq!(
        set_of(&e, range("n", None, None, p53(), None)),
        names(&["a", "b", "z"])
    );
    // -2^63 and 2^63 are the i64 limits as f64 values.
    assert_eq!(
        set_of(
            &e,
            range(
                "n",
                None,
                Some(RangeBound::Number(-9223372036854775808.0)),
                None,
                None
            )
        ),
        names(&["a", "b", "c", "d", "e2", "z"])
    );
    assert_eq!(
        set_of(
            &e,
            range(
                "n",
                None,
                None,
                None,
                Some(RangeBound::Number(9223372036854775808.0))
            )
        ),
        names(&["a", "b", "c", "d", "e2", "z"])
    );
    assert_eq!(
        set_of(
            &e,
            range(
                "n",
                Some(RangeBound::Number(9223372036854775808.0)),
                None,
                None,
                None
            )
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        set_of(
            &e,
            range(
                "n",
                None,
                Some(RangeBound::Number(-1.0)),
                Some(RangeBound::Number(0.0)),
                None
            )
        ),
        names(&["z"])
    );
}

#[test]
fn sort_orders_exactly_with_ties_by_doc_id() {
    let e = loaded();
    let asc = search(&e, "c", Some(exists("n")), sort_n(SortOrder::Asc), 20, None).unwrap();
    assert_eq!(eids(&asc), names(&["a", "z", "b", "c", "d", "e2"]));
    let desc = search(
        &e,
        "c",
        Some(exists("n")),
        sort_n(SortOrder::Desc),
        20,
        None,
    )
    .unwrap();
    assert_eq!(eids(&desc), names(&["e2", "d", "c", "b", "z", "a"]));

    // Two docs with the same value keep the doc-id order; a third value sorts first.
    let t = new_engine();
    write(
        &t,
        "c",
        vec![
            item("p", "n", FieldValue::Int64(5)),
            item("q", "n", FieldValue::Int64(5)),
            item("r", "n", FieldValue::Int64(3)),
        ],
    );
    let asc = search(&t, "c", Some(exists("n")), sort_n(SortOrder::Asc), 20, None).unwrap();
    assert_eq!(eids(&asc), names(&["r", "p", "q"]));
    let desc = search(
        &t,
        "c",
        Some(exists("n")),
        sort_n(SortOrder::Desc),
        20,
        None,
    )
    .unwrap();
    assert_eq!(eids(&desc), names(&["p", "q", "r"]));
}

#[test]
fn sort_pages_with_a_cursor_across_the_boundaries() {
    let e = loaded();
    for (order, expected) in [
        (SortOrder::Asc, names(&["a", "z", "b", "c", "d", "e2"])),
        (SortOrder::Desc, names(&["e2", "d", "c", "b", "z", "a"])),
    ] {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..100 {
            let resp =
                search(&e, "c", Some(exists("n")), sort_n(order), 2, cursor.clone()).unwrap();
            assert!(resp.hits.len() <= 2, "a page holds at most the limit");
            out.extend(eids(&resp));
            match resp.cursor {
                Some(c) => cursor = Some(c),
                None => break,
            }
        }
        assert_eq!(out, expected);
    }
}

#[test]
fn and_of_range_and_term_uses_the_generic_path() {
    let e = loaded();
    write(
        &e,
        "c",
        vec![
            item("c", "k", FieldValue::String("x".into())),
            item("d", "k", FieldValue::String("x".into())),
            item("e2", "k", FieldValue::String("x".into())),
        ],
    );
    let and_range_term = QueryNode::And(vec![
        range(
            "n",
            Some(RangeBound::Number(9007199254740992.0)),
            None,
            None,
            None,
        ),
        term("k", FieldValue::String("x".into())),
    ]);
    assert_eq!(set_of(&e, and_range_term), names(&["d", "e2"]));

    let and_term_term = QueryNode::And(vec![
        term("n", FieldValue::Int64(9007199254740993)),
        term("k", FieldValue::String("x".into())),
    ]);
    assert_eq!(set_of(&e, and_term_term), names(&["d"]));

    // Negative control: gte 2^53 gives c, d, e2; the Not removes e2.
    let and_not = QueryNode::And(vec![
        range(
            "n",
            None,
            Some(RangeBound::Number(9007199254740992.0)),
            None,
            None,
        ),
        QueryNode::Not(Box::new(term("n", FieldValue::Int64(i64::MAX)))),
    ]);
    assert_eq!(set_of(&e, and_not), names(&["c", "d"]));
}

#[test]
fn docs_without_a_value_are_not_matched_or_sorted() {
    let e = loaded();
    write(
        &e,
        "c",
        vec![item("empty", "k", FieldValue::String("x".into()))],
    );
    let query = range(
        "n",
        None,
        Some(RangeBound::Number(-9223372036854775808.0)),
        None,
        None,
    );
    assert_eq!(set_of(&e, query), names(&["a", "b", "c", "d", "e2", "z"]));
    let asc = search(&e, "c", Some(exists("n")), sort_n(SortOrder::Asc), 20, None).unwrap();
    assert_eq!(asc.hits.len(), 6);
}

#[test]
fn exact_filter_refuses_a_text_value_with_a_typed_error() {
    let e = loaded();
    let err = search(
        &e,
        "c",
        Some(term("n", FieldValue::String("abc".into()))),
        None,
        20,
        None,
    )
    .unwrap_err();
    assert!(
        matches!(
            err.downcast_ref::<StorageError>(),
            Some(StorageError::TypeMismatch { field, .. }) if field == "n"
        ),
        "a text value on an int64 field must be a typed mismatch: {err:?}"
    );

    let err = search(
        &e,
        "c",
        Some(QueryNode::Terms(TermsQuery {
            field: "n".into(),
            values: vec![FieldValue::String("abc".into())],
        })),
        None,
        20,
        None,
    )
    .unwrap_err();
    assert!(
        matches!(
            err.downcast_ref::<StorageError>(),
            Some(StorageError::TypeMismatch { field, .. }) if field == "n"
        ),
        "a text value in terms on an int64 field must be a typed mismatch: {err:?}"
    );
}

#[test]
fn number_field_is_unchanged() {
    let e = new_engine();
    write(
        &e,
        "c",
        vec![
            item("u1", "m", FieldValue::Number(1.0)),
            item("u2", "m", FieldValue::Number(2.0)),
            item("u3", "m", FieldValue::Number(3.0)),
        ],
    );
    assert_eq!(
        set_of(&e, term("m", FieldValue::Number(2.0))),
        names(&["u2"])
    );
    assert_eq!(
        set_of(
            &e,
            range("m", None, Some(RangeBound::Number(2.0)), None, None)
        ),
        names(&["u2", "u3"])
    );
    let desc = search(
        &e,
        "c",
        Some(exists("m")),
        Some(vec![SortSpec {
            field: "m".into(),
            order: SortOrder::Desc,
            missing: SortMissing::Exclude,
        }]),
        20,
        None,
    )
    .unwrap();
    assert_eq!(eids(&desc), names(&["u3", "u2", "u1"]));
}
