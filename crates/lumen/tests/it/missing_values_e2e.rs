//! A `null`, an omitted field and `[]` all mean missing for keyword, number, set, text and hash (#414).

use std::sync::Arc;

use axum_test::TestServer;
use serde_json::{json, Value};

use lumen::api::{router, AppState};
use lumen::storage::Engine;

const COLLECTION: &str = "docs";

fn open_server() -> TestServer {
    TestServer::new(router(AppState::open(Arc::new(Engine::new())))).expect("open server")
}

#[derive(Clone, Copy)]
enum Shape {
    Null,
    Omitted,
    EmptyList,
}

struct Kind {
    field_type: &'static str,
    real: Value,
    query: Value,
}

fn kind(name: &str) -> Kind {
    match name {
        "keyword" => Kind {
            field_type: "keyword",
            real: json!("alpha"),
            query: json!({ "term": { "field": "f", "value": "alpha" } }),
        },
        "number" => Kind {
            field_type: "number",
            real: json!(7),
            query: json!({ "term": { "field": "f", "value": 7 } }),
        },
        "set" => Kind {
            field_type: "set",
            real: json!(["x", "y"]),
            query: json!({ "term": { "field": "f", "value": "x" } }),
        },
        "text" => Kind {
            field_type: "text",
            real: json!("hello world"),
            query: json!({ "match": { "field": "f", "text": "hello" } }),
        },
        "hash" => Kind {
            field_type: "hash",
            real: json!("00000000000000ff"),
            query: json!({ "hamming": { "field": "f", "hash": "00000000000000ff", "max_distance": 0 } }),
        },
        other => panic!("unknown field type {other}"),
    }
}

fn exists_supported(field_type: &str) -> bool {
    !matches!(field_type, "text" | "hash")
}

async fn search(server: &TestServer, query: Value) -> Value {
    let response = server
        .post(&format!("/collections/{COLLECTION}/search"))
        .json(&json!({ "query": query, "limit": 100 }))
        .await;
    response.assert_status_ok();
    response.json()
}

fn hit_ids(body: &Value) -> Vec<String> {
    body["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .map(|hit| {
            hit["external_id"]
                .as_str()
                .expect("external_id")
                .to_string()
        })
        .collect()
}

async fn run_case(field_type: &str, shape: Shape) {
    let kind = kind(field_type);
    let server = open_server();

    server
        .put(&format!("/collections/{COLLECTION}"))
        .json(&json!({ "fields": {
            "f": { "type": kind.field_type },
            "marker": { "type": "keyword" }
        }}))
        .await
        .assert_status_ok();

    server
        .put(&format!("/collections/{COLLECTION}/docs:replace"))
        .json(&json!({ "docs": [
            { "external_id": "real", "fields": { "marker": "m", "f": kind.real } }
        ]}))
        .await
        .assert_status_ok();

    let blank_fields = match shape {
        Shape::Null => json!({ "marker": "m", "f": null }),
        Shape::Omitted => json!({ "marker": "m" }),
        Shape::EmptyList => json!({ "marker": "m", "f": [] }),
    };
    server
        .put(&format!("/collections/{COLLECTION}/docs:replace"))
        .json(&json!({ "docs": [
            { "external_id": "blank", "fields": blank_fields }
        ]}))
        .await
        .assert_status_ok();

    // The blank document is not indexed on `f`. Lumen refuses `exists` on
    // `text` and `hash` (400), so for those types the typed query below is
    // the only check (spec step 8); its exact hit list also excludes `blank`.
    if exists_supported(kind.field_type) {
        let exists = search(&server, json!({ "exists": { "field": "f" } })).await;
        assert_eq!(
            exists["total"], 1,
            "exists on f must match only the real document"
        );
        assert_eq!(hit_ids(&exists), vec!["real".to_string()]);
    }

    // Negative control: the real value is indexed and found, and `blank` is not.
    let found = search(&server, kind.query).await;
    assert_eq!(found["total"], 1, "the real value must be found");
    assert_eq!(hit_ids(&found), vec!["real".to_string()]);

    // The blank document was stored; the write did not drop it.
    let stored = search(&server, json!({ "exists": { "field": "marker" } })).await;
    assert_eq!(stored["total"], 2, "both documents must be stored");
}

#[tokio::test]
async fn null_keyword() {
    run_case("keyword", Shape::Null).await;
}

#[tokio::test]
async fn omitted_keyword() {
    run_case("keyword", Shape::Omitted).await;
}

#[tokio::test]
async fn empty_list_keyword() {
    run_case("keyword", Shape::EmptyList).await;
}

#[tokio::test]
async fn null_number() {
    run_case("number", Shape::Null).await;
}

#[tokio::test]
async fn omitted_number() {
    run_case("number", Shape::Omitted).await;
}

#[tokio::test]
async fn empty_list_number() {
    run_case("number", Shape::EmptyList).await;
}

#[tokio::test]
async fn null_set() {
    run_case("set", Shape::Null).await;
}

#[tokio::test]
async fn omitted_set() {
    run_case("set", Shape::Omitted).await;
}

#[tokio::test]
async fn empty_list_set() {
    run_case("set", Shape::EmptyList).await;
}

#[tokio::test]
async fn null_text() {
    run_case("text", Shape::Null).await;
}

#[tokio::test]
async fn omitted_text() {
    run_case("text", Shape::Omitted).await;
}

#[tokio::test]
async fn empty_list_text() {
    run_case("text", Shape::EmptyList).await;
}

#[tokio::test]
async fn null_hash() {
    run_case("hash", Shape::Null).await;
}

#[tokio::test]
async fn omitted_hash() {
    run_case("hash", Shape::Omitted).await;
}

#[tokio::test]
async fn empty_list_hash() {
    run_case("hash", Shape::EmptyList).await;
}
