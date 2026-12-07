//! match-all search (faberline/lumen#496)
//!
//! A `/search` body with `query`, `scoring` and `filter` all absent returns
//! every document of the collection in stable external-ID order, each hit
//! with a null score and `total` equal to the document count. A body with a
//! `query` still scores as before.

use axum_test::TestServer;
use serde_json::{json, Value};

use lumen::api::{router, AppState};
use lumen::storage::Engine;

const COLLECTION: &str = "search-match-all";

fn server() -> TestServer {
    let engine = std::sync::Arc::new(Engine::new());
    TestServer::new(router(AppState::open(engine))).expect("test server")
}

async fn create_collection(s: &TestServer) {
    s.put(&format!("/collections/{COLLECTION}"))
        .json(&json!({ "fields": {
            "kw": { "type": "keyword" }
        } }))
        .await
        .assert_status_ok();
}

/// Index one keyword document per external ID, in the given order.
async fn index_docs(s: &TestServer, ids: &[&str]) {
    let items: Vec<Value> = ids
        .iter()
        .map(|id| json!({ "external_id": id, "field": "kw", "value": "x" }))
        .collect();
    s.post(&format!("/collections/{COLLECTION}/index"))
        .json(&json!({ "items": items }))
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

#[tokio::test]
async fn empty_body_returns_all_documents_in_external_id_order() {
    let s = server();
    create_collection(&s).await;
    index_docs(&s, &["b", "a", "c"]).await;

    let body = search(&s, json!({})).await;
    assert_eq!(ids_of(&body), vec!["a", "b", "c"]);
    for hit in hits_of(&body) {
        assert!(
            hit["score"].is_null(),
            "a match-all hit must have a null score; got {hit}"
        );
    }
    assert_eq!(body["total"], json!(3));
}

#[tokio::test]
async fn limit_two_then_cursor_continues_with_c() {
    let s = server();
    create_collection(&s).await;
    index_docs(&s, &["b", "a", "c"]).await;

    let first = search(&s, json!({ "limit": 2 })).await;
    assert_eq!(ids_of(&first), vec!["a", "b"]);
    let cursor = first["cursor"].clone();
    assert!(!cursor.is_null(), "the first page must carry a cursor");

    let second = search(&s, json!({ "limit": 2, "cursor": cursor })).await;
    assert_eq!(ids_of(&second), vec!["c"]);
    assert_eq!(second["total"], json!(3));
}

#[tokio::test]
async fn empty_collection_returns_empty_page() {
    let s = server();
    create_collection(&s).await;

    let body = search(&s, json!({})).await;
    assert!(hits_of(&body).is_empty(), "an empty collection has no hits");
    assert_eq!(body["total"], json!(0));
}

#[tokio::test]
async fn body_with_query_still_scores() {
    let s = server();
    create_collection(&s).await;
    index_docs(&s, &["b", "a", "c"]).await;

    let body = search(
        &s,
        json!({ "query": { "term": { "field": "kw", "value": "x" } } }),
    )
    .await;
    assert_eq!(ids_of(&body), vec!["a", "b", "c"]);
    for hit in hits_of(&body) {
        assert!(
            hit["score"].is_number(),
            "a hit of a body with query must keep its score; got {hit}"
        );
    }
}

#[tokio::test]
async fn sort_still_applies_to_match_all() {
    let s = server();
    create_collection(&s).await;
    index_docs(&s, &["b", "a", "c"]).await;

    let body = search(
        &s,
        json!({ "sort": [{ "field": "kw", "order": "asc" }], "limit": 3 }),
    )
    .await;
    assert_eq!(hits_of(&body).len(), 3);
    for hit in hits_of(&body) {
        assert!(
            hit["score"].is_null(),
            "a match-all hit must have a null score; got {hit}"
        );
    }
}
