//! Search on a `decimal` field: exact term, terms, range and sort on scaled `i128` keys,
//! with a 38-digit field, a keyset cursor across ties, and a typed refusal of a number value.
//! The legacy `number` field keeps its behavior.

use crate::index::application::engine::tests::item;
use crate::index::application::engine::Engine;
use crate::index::domain::decimal::DecimalError;
use crate::shared_kernel::types::document::{FieldValue, IndexRequest};
use crate::shared_kernel::types::query::{
    QueryNode, RangeBound, RangeQuery, SortMissing, SortOrder, SortSpec, TermQuery, TermsQuery,
};
use crate::shared_kernel::types::schema::CreateCollectionRequest;
use crate::shared_kernel::types::search::{SearchRequest, SearchResponse, TrackTotal};

/// A collection `c`: `p` is `decimal(10, 2)`, `w` is `decimal(38, 2)`, `m` is the legacy
/// `number`, `k` is a keyword.
fn new_engine() -> Engine {
    let e = Engine::new();
    e.create_collection(
        "c",
        CreateCollectionRequest {
            fields: serde_json::from_value(serde_json::json!({
                "p": {"type": "decimal", "precision": 10, "scale": 2},
                "w": {"type": "decimal", "precision": 38, "scale": 2},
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

fn text(value: &str) -> FieldValue {
    FieldValue::String(value.to_string())
}

/// The docs `a`, `b`, `c`, `d` of `c`, each one decimal value of `p`, in this write order.
fn loaded() -> Engine {
    let e = new_engine();
    write(
        &e,
        "c",
        vec![
            item("a", "p", text("-1.5")),
            item("b", "p", text("1.25")),
            item("c", "p", text("1.25")),
            item("d", "p", text("10.00")),
        ],
    );
    e
}

fn search(
    e: &Engine,
    query: Option<QueryNode>,
    sort: Option<Vec<SortSpec>>,
    limit: u32,
    cursor: Option<String>,
) -> anyhow::Result<SearchResponse> {
    e.search(
        "c",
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
    let mut out = eids(&search(e, Some(query), None, 20, None).unwrap());
    out.sort();
    out
}

fn exists(field: &str) -> QueryNode {
    QueryNode::Exists(crate::shared_kernel::types::query::ExistsQuery {
        field: field.into(),
    })
}

fn sort_on(field: &str, order: SortOrder) -> Option<Vec<SortSpec>> {
    Some(vec![SortSpec {
        field: field.into(),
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

fn kw(value: &str) -> Option<RangeBound> {
    Some(RangeBound::Keyword(value.to_string()))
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
fn exact_term_matches_the_scaled_value() {
    let e = loaded();
    assert_eq!(set_of(&e, term("p", text("1.25"))), names(&["b", "c"]));
    assert!(set_of(&e, term("p", text("1.2"))).is_empty());
    assert_eq!(set_of(&e, term("p", text("-1.5"))), names(&["a"]));
    // The scale pads "10" to 10.00.
    assert_eq!(set_of(&e, term("p", text("10"))), names(&["d"]));
}

#[test]
fn terms_unions_exact_values() {
    let e = loaded();
    let query = QueryNode::Terms(TermsQuery {
        field: "p".into(),
        values: vec![text("-1.5"), text("10.00"), text("7.77")],
    });
    assert_eq!(set_of(&e, query), names(&["a", "d"]));
}

#[test]
fn range_is_exact_on_each_operator() {
    let e = loaded();
    assert_eq!(
        set_of(&e, range("p", kw("1.25"), None, None, None)),
        names(&["d"])
    );
    assert_eq!(
        set_of(&e, range("p", None, kw("1.25"), None, None)),
        names(&["b", "c", "d"])
    );
    assert_eq!(
        set_of(&e, range("p", None, None, kw("1.25"), None)),
        names(&["a"])
    );
    assert_eq!(
        set_of(&e, range("p", None, None, None, kw("1.25"))),
        names(&["a", "b", "c"])
    );
    assert_eq!(
        set_of(&e, range("p", None, kw("-1.5"), kw("10"), None)),
        names(&["a", "b", "c"])
    );
    // An inverted range is empty and does not panic.
    assert!(set_of(&e, range("p", kw("5"), None, kw("1"), None)).is_empty());
}

#[test]
fn sort_orders_a_negative_before_a_positive() {
    let e = loaded();
    let asc = search(
        &e,
        Some(exists("p")),
        sort_on("p", SortOrder::Asc),
        20,
        None,
    )
    .unwrap();
    assert_eq!(eids(&asc), names(&["a", "b", "c", "d"]));
    let desc = search(
        &e,
        Some(exists("p")),
        sort_on("p", SortOrder::Desc),
        20,
        None,
    )
    .unwrap();
    assert_eq!(eids(&desc), names(&["d", "b", "c", "a"]));
}

#[test]
fn sort_pages_with_a_cursor_across_ties() {
    let e = loaded();
    for (order, expected) in [
        (SortOrder::Asc, names(&["a", "b", "c", "d"])),
        (SortOrder::Desc, names(&["d", "b", "c", "a"])),
    ] {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..100 {
            let resp = search(
                &e,
                Some(exists("p")),
                sort_on("p", order),
                1,
                cursor.clone(),
            )
            .unwrap();
            assert!(resp.hits.len() <= 1, "a page holds at most the limit");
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
fn thirty_eight_digit_values_compare_without_loss() {
    let e = new_engine();
    let x1 = "999999999999999999999999999999999999.99";
    let x2 = "999999999999999999999999999999999999.98";
    let x3 = "-999999999999999999999999999999999999.99";
    write(
        &e,
        "c",
        vec![
            item("x1", "w", text(x1)),
            item("x2", "w", text(x2)),
            item("x3", "w", text(x3)),
        ],
    );
    // Each neighbour differs by one unit in the last place: an f64 key would merge them.
    assert_eq!(set_of(&e, term("w", text(x1))), names(&["x1"]));
    assert_eq!(set_of(&e, term("w", text(x2))), names(&["x2"]));
    assert_eq!(
        set_of(&e, range("w", kw(x2), None, None, None)),
        names(&["x1"])
    );
    assert_eq!(
        set_of(&e, range("w", None, None, kw(x2), None)),
        names(&["x3"])
    );
    let asc = search(
        &e,
        Some(exists("w")),
        sort_on("w", SortOrder::Asc),
        20,
        None,
    )
    .unwrap();
    assert_eq!(eids(&asc), names(&["x3", "x2", "x1"]));
    let desc = search(
        &e,
        Some(exists("w")),
        sort_on("w", SortOrder::Desc),
        20,
        None,
    )
    .unwrap();
    assert_eq!(eids(&desc), names(&["x1", "x2", "x3"]));
}

#[test]
fn and_of_range_and_term_uses_the_generic_path() {
    let e = loaded();
    write(
        &e,
        "c",
        vec![
            item("a", "k", text("x")),
            item("b", "k", text("x")),
            item("d", "k", text("x")),
        ],
    );
    let range_and_keyword = QueryNode::And(vec![
        range("p", None, kw("1.25"), None, None),
        term("k", text("x")),
    ]);
    assert_eq!(set_of(&e, range_and_keyword), names(&["b", "d"]));

    let term_and_keyword = QueryNode::And(vec![term("p", text("1.25")), term("k", text("x"))]);
    assert_eq!(set_of(&e, term_and_keyword), names(&["b"]));

    // The Not removes d, the only doc of gte 1.25 with p = 10.00.
    let and_not = QueryNode::And(vec![
        range("p", None, kw("1.25"), None, None),
        QueryNode::Not(Box::new(term("p", text("10.00")))),
    ]);
    assert_eq!(set_of(&e, and_not), names(&["b", "c"]));
}

#[test]
fn a_number_value_in_a_decimal_filter_is_refused_with_a_typed_error() {
    let e = loaded();
    let refused = |query: QueryNode| {
        let err = search(&e, Some(query), None, 20, None).unwrap_err();
        matches!(
            err.downcast_ref::<DecimalError>(),
            Some(DecimalError::NotAString(_))
        )
    };
    assert!(refused(term("p", FieldValue::Number(1.25))));
    assert!(refused(term("p", FieldValue::Int64(1))));
    assert!(refused(QueryNode::Terms(TermsQuery {
        field: "p".into(),
        values: vec![FieldValue::Number(1.0)],
    })));
    assert!(refused(range(
        "p",
        Some(RangeBound::Number(1.0)),
        None,
        None,
        None
    )));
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
        Some(exists("m")),
        sort_on("m", SortOrder::Desc),
        20,
        None,
    )
    .unwrap();
    assert_eq!(eids(&desc), names(&["u3", "u2", "u1"]));
}
