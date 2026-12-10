//! `scoring` with `filter` (#313): the intersection of the two result sets,
//! with the scores of `scoring` alone, and the refusals that stay in force.

use std::collections::BTreeMap;

use crate::index::application::engine::search::tests::score_of;
use crate::index::application::engine::tests::item;
use crate::index::application::engine::Engine;
use crate::shared_kernel::types::document::{FieldValue, IndexRequest};
use crate::shared_kernel::types::query::{
    IdsQuery, MatchOp, MatchQuery, QueryNode, RrfQuery, SortMissing, SortOrder, SortSpec, TermQuery,
};
use crate::shared_kernel::types::schema::{
    Analyzer, CreateCollectionRequest, FieldSpec, FieldType,
};
use crate::shared_kernel::types::search::{SearchHit, SearchRequest, SearchResponse};
use lumen_shared_kernel::types::search::TrackTotal;

fn field_spec(field_type: FieldType, analyzer: Option<Analyzer>) -> FieldSpec {
    FieldSpec {
        field_type,
        analyzer,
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

fn schema() -> CreateCollectionRequest {
    let mut fields = BTreeMap::new();
    fields.insert(
        "body".into(),
        field_spec(FieldType::Text, Some(Analyzer::WhitespaceLower)),
    );
    fields.insert("tag".into(), field_spec(FieldType::Keyword, None));
    CreateCollectionRequest { fields }
}

/// Four documents. `body` holds the term counts that set the BM25 order, and
/// `tag` splits them into `a` (d1, d3, d4) and `b` (d2).
fn engine() -> Engine {
    let e = Engine::new();
    e.create_collection("c", schema()).unwrap();
    e.index(
        "c",
        IndexRequest {
            items: vec![
                item(
                    "d1",
                    "body",
                    FieldValue::String("rust rust rust pad pad".into()),
                ),
                item("d1", "tag", FieldValue::String("a".into())),
                item(
                    "d2",
                    "body",
                    FieldValue::String("rust pad pad pad pad".into()),
                ),
                item("d2", "tag", FieldValue::String("b".into())),
                item(
                    "d3",
                    "body",
                    FieldValue::String("rust rust pad pad pad".into()),
                ),
                item("d3", "tag", FieldValue::String("a".into())),
                item(
                    "d4",
                    "body",
                    FieldValue::String("go pad pad pad pad".into()),
                ),
                item("d4", "tag", FieldValue::String("a".into())),
            ],
            request_id: None,
        },
    )
    .unwrap();
    e
}

fn request(
    query: Option<QueryNode>,
    scoring: Option<QueryNode>,
    filter: Option<QueryNode>,
) -> SearchRequest {
    SearchRequest {
        query,
        limit: 50,
        offset: 0,
        cursor: None,
        routing_key: None,
        sort: None,
        track_total: TrackTotal::Exact,
        collapse: None,
        scoring,
        filter,
    }
}

fn run(e: &Engine, scoring: Option<QueryNode>, filter: Option<QueryNode>) -> SearchResponse {
    e.search("c", request(None, scoring, filter)).unwrap()
}

fn ids(r: &SearchResponse) -> Vec<String> {
    r.hits.iter().map(|h| h.external_id.clone()).collect()
}

fn match_node(text: &str, op: MatchOp) -> QueryNode {
    QueryNode::Match(MatchQuery {
        field: "body".into(),
        text: text.into(),
        op,
    })
}

fn tag_term(value: &str) -> QueryNode {
    QueryNode::Term(TermQuery {
        field: "tag".into(),
        value: FieldValue::String(value.into()),
    })
}

#[test]
fn or_match_with_filter_is_the_intersection_and_scores_are_neutral() {
    let e = engine();
    let node = match_node("rust", MatchOp::Or);
    let alone = run(&e, Some(node.clone()), None);
    assert_eq!(ids(&alone), vec!["d1", "d3", "d2"]);
    let with_filter = run(&e, Some(node), Some(tag_term("a")));
    assert_eq!(ids(&with_filter), vec!["d1", "d3"]);
    assert_eq!(with_filter.total, 2);
    for id in ["d1", "d3"] {
        assert_eq!(
            score_of(&with_filter.hits, id),
            score_of(&alone.hits, id),
            "score of {id} must equal the scoring-alone score"
        );
    }
}

#[test]
fn and_match_default_op_with_filter() {
    let e = engine();
    let node = match_node("rust pad", MatchOp::And);
    let alone = run(&e, Some(node.clone()), None);
    let with_filter = run(&e, Some(node), Some(tag_term("a")));
    assert_eq!(ids(&with_filter), vec!["d1", "d3"]);
    // The order of the filtered ids equals their order in the alone run.
    let alone_order: Vec<String> = ids(&alone)
        .into_iter()
        .filter(|id| id == "d1" || id == "d3")
        .collect();
    assert_eq!(ids(&with_filter), alone_order);
    for id in ["d1", "d3"] {
        assert_eq!(score_of(&with_filter.hits, id), score_of(&alone.hits, id));
    }
}

#[test]
fn two_term_or_match_with_filter() {
    let e = engine();
    let node = match_node("rust go", MatchOp::Or);
    let alone = run(&e, Some(node.clone()), None);
    let with_filter = run(&e, Some(node), Some(tag_term("a")));
    let mut set = ids(&with_filter);
    set.sort();
    assert_eq!(set, vec!["d1", "d3", "d4"]);
    assert_eq!(with_filter.total, 3);
    for id in ["d1", "d3", "d4"] {
        assert_eq!(score_of(&with_filter.hits, id), score_of(&alone.hits, id));
    }
}

#[test]
fn negative_control_filter_removing_the_top_hit_changes_the_set_only() {
    let e = engine();
    let node = match_node("rust", MatchOp::Or);
    let alone = run(&e, Some(node.clone()), None);
    // d1 is the top hit of the scoring alone.
    assert_eq!(ids(&alone)[0], "d1");
    let not_d1 = QueryNode::Not(Box::new(QueryNode::Ids(IdsQuery {
        values: vec!["d1".into()],
    })));
    let with_filter = run(&e, Some(node), Some(not_d1));
    assert_eq!(ids(&with_filter), vec!["d3", "d2"]);
    assert_eq!(
        score_of(&with_filter.hits, "d3"),
        score_of(&alone.hits, "d3")
    );
    assert_eq!(
        score_of(&with_filter.hits, "d2"),
        score_of(&alone.hits, "d2")
    );
}

#[test]
fn scoring_alone_keeps_scores() {
    let e = engine();
    let node = match_node("rust", MatchOp::Or);
    let as_scoring = run(&e, Some(node.clone()), None);
    let as_query = e.search("c", request(Some(node), None, None)).unwrap();
    assert_eq!(ids(&as_scoring), ids(&as_query));
    assert_eq!(as_scoring.total, as_query.total);
    for hit in &as_scoring.hits {
        assert!(hit.score.is_some(), "scoring-alone hit must keep its score");
        assert_eq!(hit.score, score_of_opt(&as_query.hits, &hit.external_id));
    }
}

fn score_of_opt(hits: &[SearchHit], eid: &str) -> Option<f32> {
    hits.iter()
        .find(|h| h.external_id == eid)
        .and_then(|h| h.score)
}

#[test]
fn filter_matching_nothing_gives_an_empty_page() {
    let e = engine();
    let r = run(
        &e,
        Some(match_node("rust", MatchOp::Or)),
        Some(tag_term("zzz")),
    );
    assert!(r.hits.is_empty());
    assert_eq!(r.total, 0);
}

#[test]
fn offset_and_limit_page_the_intersection() {
    let e = engine();
    let mut req = request(
        None,
        Some(match_node("rust", MatchOp::Or)),
        Some(tag_term("a")),
    );
    req.limit = 1;
    req.offset = 1;
    let r = e.search("c", req).unwrap();
    assert_eq!(ids(&r), vec!["d3"]);
    assert_eq!(r.total, 2);
}

#[test]
fn vector_scoring_is_refused() {
    let e = engine();
    let rrf = QueryNode::Rrf(RrfQuery {
        queries: vec![match_node("rust", MatchOp::Or)],
        k: 60,
    });
    let not_rrf = QueryNode::Not(Box::new(rrf.clone()));
    for node in [rrf, not_rrf] {
        let with_filter = e.search("c", request(None, Some(node.clone()), Some(tag_term("a"))));
        let err = with_filter.expect_err("rrf in scoring with filter must be refused");
        assert!(
            err.to_string().contains("not supported inside scoring"),
            "{err}"
        );
        let alone = e.search("c", request(None, Some(node), None));
        let err = alone.expect_err("rrf in scoring alone must be refused");
        assert!(
            err.to_string().contains("not supported inside scoring"),
            "{err}"
        );
    }
}

#[test]
fn sort_collapse_and_cursor_are_refused_with_scoring_and_filter() {
    let e = engine();
    let node = || match_node("rust", MatchOp::Or);

    let mut with_sort = request(None, Some(node()), Some(tag_term("a")));
    with_sort.sort = Some(vec![SortSpec {
        field: "tag".into(),
        order: SortOrder::default(),
        missing: SortMissing::default(),
    }]);
    assert!(e.search("c", with_sort).is_err(), "sort must be refused");

    let mut with_collapse = request(None, Some(node()), Some(tag_term("a")));
    with_collapse.collapse = Some("tag".into());
    assert!(
        e.search("c", with_collapse).is_err(),
        "collapse must be refused"
    );

    let mut with_cursor = request(None, Some(node()), Some(tag_term("a")));
    with_cursor.cursor = Some("x".into());
    assert!(
        e.search("c", with_cursor).is_err(),
        "cursor must be refused"
    );
}

#[test]
fn query_with_scoring_or_filter_is_refused() {
    let e = engine();
    let q = || Some(match_node("rust", MatchOp::Or));
    assert!(e
        .search(
            "c",
            request(q(), Some(match_node("rust", MatchOp::Or)), None)
        )
        .is_err());
    assert!(e
        .search("c", request(q(), None, Some(tag_term("a"))))
        .is_err());
}
