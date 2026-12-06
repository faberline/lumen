use std::sync::Arc;

use axum::http::{Method, StatusCode};
use axum_test::TestServer;
use serde_json::{json, Value};

use lumen::api::{router, AppState};
use lumen::storage::Engine;

fn server() -> TestServer {
    let engine = Arc::new(Engine::new());
    TestServer::new(router(AppState::open(engine))).expect("test server")
}

/// One document in a keyword collection, the same shape as `search_page_bounds_e2e`.
async fn seed(server: &TestServer) {
    server
        .put("/collections/ties")
        .json(&json!({ "fields": { "group": { "type": "keyword" } } }))
        .await
        .assert_status_ok();
    server
        .post("/collections/ties/index")
        .json(&json!({
            "items": [
                { "external_id": "alpha", "field": "group", "value": "same" }
            ]
        }))
        .await
        .assert_status_ok();
}

fn term_query() -> Value {
    json!({ "query": { "term": { "field": "group", "value": "same" } } })
}

fn with_field(field: &str) -> Value {
    let mut body = term_query();
    body[field] = json!({ "term": { "field": "group", "value": "same" } });
    body
}

#[tokio::test]
async fn search_with_scoring_is_refused_with_a_typed_400() {
    let server = server();
    seed(&server).await;
    let response = server
        .post("/collections/ties/search")
        .json(&with_field("scoring"))
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);
    let body: Value = response.json();
    assert_eq!(body["error"], "scoring_filter_with_query");
}

#[tokio::test]
async fn search_with_filter_is_refused_with_a_typed_400() {
    let server = server();
    seed(&server).await;
    let response = server
        .post("/collections/ties/search")
        .json(&with_field("filter"))
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);
    let body: Value = response.json();
    assert_eq!(body["error"], "scoring_filter_with_query");
}

#[tokio::test]
async fn query_method_with_scoring_is_refused_too() {
    let server = server();
    seed(&server).await;
    let response = server
        .method(Method::from_bytes(b"QUERY").unwrap(), "/collections/ties")
        .json(&with_field("scoring"))
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);
    let body: Value = response.json();
    assert_eq!(body["error"], "scoring_filter_with_query");
}

/// `query` is optional since #494. Since #495 a `filter` without `query` is
/// the whole query: it is served, and every hit has a null score.
#[tokio::test]
async fn filter_without_query_is_served_with_null_scores() {
    let server = server();
    seed(&server).await;
    let response = server
        .post("/collections/ties/search")
        .json(&json!({ "filter": { "term": { "field": "group", "value": "same" } } }))
        .await;
    response.assert_status_ok();
    let body: Value = response.json();
    let hits = body["hits"].as_array().expect("hits array");
    assert!(!hits.is_empty(), "expected at least one hit; got {body}");
    assert!(
        hits.iter().all(|hit| hit["score"].is_null()),
        "every filter-only hit has a null score; got {body}"
    );
}

/// `scoring` alone is still refused: the engine does not run it yet (#313).
#[tokio::test]
async fn scoring_without_query_is_still_refused_as_not_supported() {
    let server = server();
    seed(&server).await;
    let response = server
        .post("/collections/ties/search")
        .json(&json!({ "scoring": { "term": { "field": "group", "value": "same" } } }))
        .await;
    response.assert_status(StatusCode::BAD_REQUEST);
    let body: Value = response.json();
    assert_eq!(body["error"], "scoring_filter_not_supported");
}

/// Negative control: a request with only `query` is not refused.
#[tokio::test]
async fn query_only_request_behaves_as_before() {
    let server = server();
    seed(&server).await;
    let response = server
        .post("/collections/ties/search")
        .json(&term_query())
        .await;
    response.assert_status_ok();
    let body: Value = response.json();
    assert_eq!(body["hits"].as_array().map(Vec::len), Some(1));
    assert_eq!(body["total"], 1);
}

#[tokio::test]
async fn refused_request_changes_nothing() {
    let server = server();
    seed(&server).await;
    server
        .post("/collections/ties/search")
        .json(&with_field("filter"))
        .await
        .assert_status(StatusCode::BAD_REQUEST);
    let response = server
        .post("/collections/ties/search")
        .json(&term_query())
        .await;
    response.assert_status_ok();
    let body: Value = response.json();
    assert_eq!(body["hits"].as_array().map(Vec::len), Some(1));
    assert_eq!(body["total"], 1);
}

/// Batch items are flattened `SearchRequest`s too: a `filter` on one item is
/// refused as a per-item error, and the other item still runs (the batch
/// contract keeps one result per item, in order).
#[tokio::test]
async fn batch_item_with_filter_is_refused_per_item() {
    let server = server();
    seed(&server).await;
    let term = json!({ "term": { "field": "group", "value": "same" } });
    let response = server
        .post("/collections:search")
        .json(&json!({
            "searches": [
                { "collection": "ties", "query": term, "filter": term },
                { "collection": "ties", "query": term }
            ]
        }))
        .await;
    response.assert_status_ok();
    let body: Value = response.json();
    let results = body["results"].as_array().expect("results");
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["status"], "error");
    assert_eq!(results[0]["code"], "scoring_filter_with_query");
    assert_eq!(results[1]["status"], "ok");
    assert_eq!(
        results[1]["response"]["hits"].as_array().map(Vec::len),
        Some(1)
    );
}
