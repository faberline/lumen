//! `scoring` with `filter` over HTTP (faberline/lumen#313).
//!
//! `scoring` alone is served with scores. `scoring` with `filter` returns the
//! documents of `scoring` that `filter` also matches, with the scores of
//! `scoring` alone. A body with `query` together with `scoring` or `filter`
//! stays HTTP 400, and so does a batch item with `query` and `scoring`.

use std::sync::Arc;

use axum::http::StatusCode;
use axum_test::TestServer;
use serde_json::{json, Value};

use lumen::api::{router, AppState};
use lumen::storage::Engine;

const COLLECTION: &str = "scoring-filter-intersection";

fn server() -> TestServer {
    let engine = Arc::new(Engine::new());
    TestServer::new(router(AppState::open(engine))).expect("test server")
}

async fn create_collection(s: &TestServer) {
    s.put(&format!("/collections/{COLLECTION}"))
        .json(&json!({ "fields": {
            "body": { "type": "text" },
            "tag": { "type": "keyword" }
        } }))
        .await
        .assert_status_ok();
    s.post(&format!("/collections/{COLLECTION}/index"))
        .json(&json!({ "items": [
            { "external_id": "d1", "field": "body", "value": "rust rust rust pad pad" },
            { "external_id": "d1", "field": "tag", "value": "a" },
            { "external_id": "d2", "field": "body", "value": "rust pad pad pad pad" },
            { "external_id": "d2", "field": "tag", "value": "b" },
            { "external_id": "d3", "field": "body", "value": "rust rust pad pad pad" },
            { "external_id": "d3", "field": "tag", "value": "a" },
            { "external_id": "d4", "field": "body", "value": "go pad pad pad pad" },
            { "external_id": "d4", "field": "tag", "value": "a" }
        ]}))
        .await
        .assert_status_ok();
}

fn ids_of(body: &Value) -> Vec<String> {
    body["hits"]
        .as_array()
        .expect("hits is an array")
        .iter()
        .map(|h| h["external_id"].as_str().expect("external_id").to_string())
        .collect()
}

fn score_of(body: &Value, eid: &str) -> Value {
    body["hits"]
        .as_array()
        .expect("hits is an array")
        .iter()
        .find(|h| h["external_id"] == eid)
        .unwrap_or_else(|| panic!("{eid} not in hits: {body}"))["score"]
        .clone()
}

async fn search(s: &TestServer, body: Value) -> Value {
    let res = s
        .post(&format!("/collections/{COLLECTION}/search"))
        .json(&body)
        .await;
    res.assert_status_ok();
    res.json::<Value>()
}

#[tokio::test]
async fn scoring_and_filter_return_the_intersection_with_neutral_scores() {
    let s = server();
    create_collection(&s).await;
    // No `op` in the match: the default is `and`, and `rust` is one term.
    let scoring = json!({ "match": { "field": "body", "text": "rust" } });
    let filter = json!({ "term": { "field": "tag", "value": "a" } });

    let with_filter = search(&s, json!({ "scoring": scoring, "filter": filter })).await;
    assert_eq!(ids_of(&with_filter), vec!["d1", "d3"]);
    assert_eq!(with_filter["total"], json!(2));

    let alone = search(&s, json!({ "scoring": scoring })).await;
    assert_eq!(ids_of(&alone), vec!["d1", "d3", "d2"]);
    assert_eq!(score_of(&with_filter, "d1"), score_of(&alone, "d1"));
    assert_eq!(score_of(&with_filter, "d3"), score_of(&alone, "d3"));
}

#[tokio::test]
async fn scoring_alone_is_served_with_scores() {
    let s = server();
    create_collection(&s).await;
    let body = search(
        &s,
        json!({ "scoring": { "match": { "field": "body", "text": "rust", "op": "or" } } }),
    )
    .await;
    assert_eq!(ids_of(&body).len(), 3);
    for hit in body["hits"].as_array().expect("hits") {
        assert!(
            hit["score"].is_number(),
            "scoring hit must keep its score: {hit}"
        );
    }
}

#[tokio::test]
async fn query_with_scoring_is_still_400() {
    let s = server();
    create_collection(&s).await;
    let term = json!({ "term": { "field": "tag", "value": "a" } });
    let res = s
        .post(&format!("/collections/{COLLECTION}/search"))
        .json(&json!({ "query": term, "scoring": term }))
        .await;
    res.assert_status(StatusCode::BAD_REQUEST);
    let refusal: Value = res.json();
    assert_eq!(refusal["error"], "scoring_filter_with_query");
}

#[tokio::test]
async fn batch_search_runs_scoring_and_filter() {
    let s = server();
    create_collection(&s).await;
    let response = s
        .post("/collections:search")
        .json(&json!({
            "searches": [
                {
                    "collection": COLLECTION,
                    "scoring": { "match": { "field": "body", "text": "rust" } },
                    "filter": { "term": { "field": "tag", "value": "a" } }
                }
            ]
        }))
        .await;
    response.assert_status_ok();
    let body: Value = response.json();
    let results = body["results"].as_array().expect("results");
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["status"], "ok", "item must run: {body}");
    assert_eq!(ids_of(&results[0]["response"]), vec!["d1", "d3"]);
}
