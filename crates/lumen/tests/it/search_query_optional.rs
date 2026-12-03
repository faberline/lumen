//! `SearchRequest.query` is optional at the wire (faberline/lumen#494).
//!
//! A `/search` body without `query`, `scoring` and `filter` parses, and the
//! engine refuses it with HTTP 400 `query is required` until the match-all
//! child lands. A body with a `query` is served as before.

use axum::http::StatusCode;
use axum_test::TestServer;
use serde_json::{json, Value};

use lumen::api::{router, AppState};
use lumen::storage::Engine;

const COLLECTION: &str = "search-query-optional";

fn server() -> TestServer {
    let engine = std::sync::Arc::new(Engine::new());
    TestServer::new(router(AppState::open(engine))).expect("test server")
}

async fn create_collection(s: &TestServer) {
    s.put(&format!("/collections/{COLLECTION}"))
        .json(&json!({ "fields": { "kw": { "type": "keyword" } } }))
        .await
        .assert_status_ok();
    s.post(&format!("/collections/{COLLECTION}/index"))
        .json(&json!({ "items": [
            { "external_id": "d1", "field": "kw", "value": "rust" }
        ]}))
        .await
        .assert_status_ok();
}

#[tokio::test]
async fn search_without_query_scoring_filter_is_400() {
    let s = server();
    create_collection(&s).await;

    let res = s
        .post(&format!("/collections/{COLLECTION}/search"))
        .json(&json!({ "limit": 5 }))
        .await;
    res.assert_status(StatusCode::BAD_REQUEST);
    assert!(
        res.text().contains("query is required"),
        "a search without query must say `query is required`; got body={}",
        res.text()
    );
}

#[tokio::test]
async fn search_with_query_still_200() {
    // Negative control: the same route with a valid query is still served.
    let s = server();
    create_collection(&s).await;

    let res = s
        .post(&format!("/collections/{COLLECTION}/search"))
        .json(&json!({
            "query": { "term": { "field": "kw", "value": "rust" } },
            "limit": 5
        }))
        .await;
    res.assert_status_ok();
    assert_eq!(res.json::<Value>()["total"], 1);
}
