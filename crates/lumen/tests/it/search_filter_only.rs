//! filter-only search (faberline/lumen#495)
//!
//! A `/search` body with `filter` and without `query` and `scoring` returns
//! the matching documents with a null score, in the same order and with the
//! same `total` as the same node sent as `query`. A body with `query` together
//! with `filter` or `scoring` is refused with HTTP 400. `scoring` without
//! `query` is served with scores since #313 (see `search_scoring_filter_intersection`).

use axum::http::StatusCode;
use axum_test::TestServer;
use serde_json::{json, Value};

use lumen::api::{router, AppState};
use lumen::storage::Engine;

const COLLECTION: &str = "search-filter-only";

fn server() -> TestServer {
    let engine = std::sync::Arc::new(Engine::new());
    TestServer::new(router(AppState::open(engine))).expect("test server")
}

async fn create_collection(s: &TestServer) {
    s.put(&format!("/collections/{COLLECTION}"))
        .json(&json!({ "fields": {
            "kw": { "type": "keyword" },
            "path": { "type": "keyword" },
            "num": { "type": "number" },
            "opt": { "type": "keyword" }
        } }))
        .await
        .assert_status_ok();
    s.post(&format!("/collections/{COLLECTION}/index"))
        .json(&json!({ "items": [
            { "external_id": "a", "field": "kw", "value": "rust" },
            { "external_id": "a", "field": "path", "value": "root/x" },
            { "external_id": "a", "field": "num", "value": 1 },
            { "external_id": "b", "field": "kw", "value": "rust" },
            { "external_id": "b", "field": "path", "value": "root/y" },
            { "external_id": "b", "field": "num", "value": 5 },
            { "external_id": "b", "field": "opt", "value": "present" },
            { "external_id": "c", "field": "kw", "value": "go" },
            { "external_id": "c", "field": "path", "value": "other/z" },
            { "external_id": "c", "field": "num", "value": 9 },
            { "external_id": "c", "field": "opt", "value": "present" }
        ]}))
        .await
        .assert_status_ok();
}

fn hits_of(body: &Value) -> &Vec<Value> {
    body["hits"].as_array().expect("hits is an array")
}

fn ids_of(body: &Value) -> Vec<String> {
    hits_of(body)
        .iter()
        .map(|h| h["external_id"].as_str().expect("external_id").to_string())
        .collect()
}

async fn search(s: &TestServer, body: Value) -> Value {
    let res = s
        .post(&format!("/collections/{COLLECTION}/search"))
        .json(&body)
        .await;
    res.assert_status_ok();
    res.json::<Value>()
}

/// The same node, sent once as `filter` and once as `query`, must return the
/// same external IDs in the same order. The `filter` hits have null scores,
/// and `total` is exact.
async fn compare(s: &TestServer, node: Value, expected: Vec<&str>) {
    let as_filter = search(
        s,
        json!({ "filter": node, "limit": 20, "track_total": { "mode": "exact" } }),
    )
    .await;
    let ids = ids_of(&as_filter);
    assert_eq!(ids, expected, "filter ids differ from the expected list");
    for hit in hits_of(&as_filter) {
        assert!(
            hit["score"].is_null(),
            "a filter-only hit must have a null score; got {hit}"
        );
    }
    assert_eq!(as_filter["total"], json!(expected.len()));

    let as_query = search(
        s,
        json!({ "query": node, "limit": 20, "track_total": { "mode": "exact" } }),
    )
    .await;
    assert_eq!(
        ids_of(&as_query),
        ids,
        "filter ids must equal the same node sent as query, in order"
    );
}

#[tokio::test]
async fn filter_ids() {
    let s = server();
    create_collection(&s).await;
    compare(
        &s,
        json!({ "ids": { "values": ["a", "c"] } }),
        vec!["a", "c"],
    )
    .await;
}

#[tokio::test]
async fn filter_prefix() {
    let s = server();
    create_collection(&s).await;
    compare(
        &s,
        json!({ "prefix": { "field": "path", "value": "root/" } }),
        vec!["a", "b"],
    )
    .await;
}

#[tokio::test]
async fn filter_range() {
    let s = server();
    create_collection(&s).await;
    compare(
        &s,
        json!({ "range": { "field": "num", "gte": 2, "lte": 9 } }),
        vec!["b", "c"],
    )
    .await;
}

#[tokio::test]
async fn filter_exists() {
    let s = server();
    create_collection(&s).await;
    compare(&s, json!({ "exists": { "field": "opt" } }), vec!["b", "c"]).await;
}

#[tokio::test]
async fn filter_not_in_and() {
    let s = server();
    create_collection(&s).await;
    compare(
        &s,
        json!({ "and": [
            { "term": { "field": "kw", "value": "rust" } },
            { "not": { "term": { "field": "path", "value": "root/y" } } }
        ] }),
        vec!["a"],
    )
    .await;
}

#[tokio::test]
async fn filter_matching_nothing_is_empty() {
    // Negative control: no match gives an empty page and total 0.
    let s = server();
    create_collection(&s).await;
    let body = search(
        &s,
        json!({
            "filter": { "term": { "field": "kw", "value": "nothing" } },
            "track_total": { "mode": "exact" }
        }),
    )
    .await;
    assert!(hits_of(&body).is_empty(), "expected no hits; got {body}");
    assert_eq!(body["total"], json!(0));
}

#[tokio::test]
async fn query_plus_filter_is_400() {
    let s = server();
    create_collection(&s).await;

    let res = s
        .post(&format!("/collections/{COLLECTION}/search"))
        .json(&json!({
            "query": { "term": { "field": "kw", "value": "rust" } },
            "filter": { "term": { "field": "kw", "value": "rust" } }
        }))
        .await;
    res.assert_status(StatusCode::BAD_REQUEST);
    let refusal: Value = res.json();
    assert_eq!(
        refusal["error"], "scoring_filter_with_query",
        "query plus filter must be refused by the HTTP validator; got body={refusal}"
    );

    // Negative control: the filter alone is served (200).
    let body = search(
        &s,
        json!({
            "filter": { "term": { "field": "kw", "value": "rust" } },
            "track_total": { "mode": "exact" }
        }),
    )
    .await;
    assert_eq!(ids_of(&body), vec!["a", "b"]);
}

#[tokio::test]
async fn scoring_with_query_is_400() {
    let s = server();
    create_collection(&s).await;
    let term = json!({ "term": { "field": "kw", "value": "rust" } });
    // (body, expected typed error kind of the HTTP validator of #322)
    let cases = [
        (
            json!({ "query": term, "scoring": term }),
            "scoring_filter_with_query",
        ),
        (
            json!({ "query": term, "filter": term }),
            "scoring_filter_with_query",
        ),
    ];
    for (body, kind) in cases {
        let res = s
            .post(&format!("/collections/{COLLECTION}/search"))
            .json(&body)
            .await;
        res.assert_status(StatusCode::BAD_REQUEST);
        let refusal: Value = res.json();
        assert_eq!(
            refusal["error"], kind,
            "body={body} must be refused as {kind}; got={refusal}"
        );
    }
}

#[tokio::test]
async fn query_alone_still_has_scores() {
    // Guard: a plain query keeps its scores; only the filter form nulls them.
    let s = server();
    create_collection(&s).await;
    let body = search(
        &s,
        json!({ "query": { "term": { "field": "kw", "value": "rust" } } }),
    )
    .await;
    assert_eq!(hits_of(&body).len(), 2);
    for hit in hits_of(&body) {
        assert!(
            hit["score"].is_number(),
            "a query hit must keep its numeric score; got {hit}"
        );
    }
}

#[tokio::test]
async fn filter_with_sort_and_limit() {
    let s = server();
    create_collection(&s).await;
    let body = search(
        &s,
        json!({
            "filter": { "range": { "field": "num", "gte": 1 } },
            "sort": [{ "field": "num", "order": "desc" }],
            "limit": 2
        }),
    )
    .await;
    assert_eq!(ids_of(&body), vec!["c", "b"]);
    for hit in hits_of(&body) {
        assert!(
            hit["score"].is_null(),
            "sorted filter hit must be null-scored; got {hit}"
        );
    }
}
