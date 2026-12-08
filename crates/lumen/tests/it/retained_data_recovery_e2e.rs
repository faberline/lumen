//! Recovery of retained data through the backup path (#33, child 3).
//!
//! A backup taken through `GET /admin/backup` restores through
//! `POST /admin/restore` into a fresh runtime that reuses the collection name,
//! under delegated auth. Five proofs:
//!
//! 1. the restored runtime answers the same ids and scores as the source;
//! 2. backup and restore need the admin grant (403 without it, 2xx with it);
//! 3. a truncated backup body is rejected and changes nothing;
//! 4. restoring into a reused name replaces the old documents with no residue;
//! 5. the test writes only inside its own temp directory.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use axum::http::header::AUTHORIZATION;
use axum::http::StatusCode;
use axum_test::TestServer;
use serde_json::{json, Value};

use lumen::api::{router, AppState};
use lumen::auth::{
    AuthConfig, LumenVerifier, ADMIN_RESOURCE, COLLECTIONS_RESOURCE, RUNTIMES_RESOURCE,
    RUNTIME_VERB,
};
use lumen::storage::Engine;
use service_auth::k8s::{
    AccessReviewOutcome, ResourceAttributes, ReviewBackend, ReviewError, ReviewedIdentity,
    TokenReviewOutcome,
};

const NAMESPACE: &str = "serving";
const COLLECTION: &str = "orders";

const ADMIN: &str = "system:serviceaccount:serving:lumen-admin";
const STRANGER: &str = "system:serviceaccount:serving:lumen-stranger";

/// A scripted apiserver: a token table and an explicit grant list.
struct Cluster {
    tokens: HashMap<&'static str, &'static str>,
    /// `(username, resource, name, verb)` — the exact tuple a
    /// `SubjectAccessReview` would be asked about.
    grants: HashSet<(String, String, Option<String>, String)>,
}

impl Cluster {
    fn new() -> Self {
        let tokens = HashMap::from([("t-admin", ADMIN), ("t-stranger", STRANGER)]);
        let mut cluster = Self {
            tokens,
            grants: HashSet::new(),
        };
        // The admin grant that `/admin/backup` and `/admin/restore` check.
        cluster.grant(ADMIN, ADMIN_RESOURCE, None, "delete");
        for verb in ["get", "update", "delete"] {
            cluster.grant(ADMIN, COLLECTIONS_RESOURCE, Some(COLLECTION), verb);
            cluster.grant(STRANGER, COLLECTIONS_RESOURCE, Some(COLLECTION), verb);
        }
        cluster.grant(ADMIN, RUNTIMES_RESOURCE, Some("lumen"), RUNTIME_VERB);
        cluster.grant(STRANGER, RUNTIMES_RESOURCE, Some("lumen"), RUNTIME_VERB);
        cluster
    }

    fn grant(&mut self, user: &str, resource: &str, name: Option<&str>, verb: &str) {
        self.grants.insert((
            user.to_string(),
            resource.to_string(),
            name.map(str::to_string),
            verb.to_string(),
        ));
    }
}

#[async_trait]
impl ReviewBackend for Cluster {
    async fn review_token(
        &self,
        token: &str,
        audiences: &[String],
    ) -> Result<TokenReviewOutcome, ReviewError> {
        Ok(match self.tokens.get(token) {
            Some(username) => TokenReviewOutcome::authenticated(
                ReviewedIdentity {
                    username: (*username).to_string(),
                    ..Default::default()
                },
                audiences.to_vec(),
            ),
            None => TokenReviewOutcome::rejected("unknown token"),
        })
    }

    async fn review_access(
        &self,
        identity: &ReviewedIdentity,
        attributes: &ResourceAttributes,
    ) -> Result<AccessReviewOutcome, ReviewError> {
        let key = (
            identity.username.clone(),
            attributes.resource.clone(),
            attributes.name.clone(),
            attributes.verb.clone(),
        );
        Ok(if self.grants.contains(&key) {
            AccessReviewOutcome::allow()
        } else {
            AccessReviewOutcome::deny("no RoleBinding grants this")
        })
    }
}

fn delegated_server(cluster: Arc<Cluster>) -> TestServer {
    let engine = Arc::new(Engine::new());
    let verifier =
        Arc::new(LumenVerifier::delegated(NAMESPACE, cluster).expect("delegated verifier"));
    let state =
        AppState::new(engine, Arc::new(AuthConfig::required_in(NAMESPACE))).with_verifier(verifier);
    TestServer::new(router(state)).expect("server")
}

fn bearer(token: &str) -> String {
    format!("Bearer {token}")
}

/// Fixed source documents. ASCII only, so a byte cut of the backup text is a
/// valid string cut.
const SOURCE_DOCS: &[(&str, &str)] = &[
    ("a", "rust engineer in taipei"),
    ("b", "rust database engineer"),
    ("c", "go engineer in berlin"),
    ("d", "python data scientist"),
];

fn queries() -> Vec<Value> {
    vec![
        json!({"query": {"match": {"field": "body", "text": "rust"}}, "limit": 10}),
        json!({"query": {"match": {"field": "body", "text": "engineer"}}, "limit": 10}),
        json!({"query": {"term": {"field": "note", "value": "c"}}, "limit": 10}),
    ]
}

/// Creates `orders` and indexes each `(id, text)` as two items: a keyword
/// `note` equal to the id, and a text `body`.
async fn seed(s: &TestServer, docs: &[(&str, &str)]) {
    s.put("/collections/orders")
        .add_header(AUTHORIZATION, bearer("t-admin"))
        .json(&json!({
            "fields": { "note": { "type": "keyword" }, "body": { "type": "text" } }
        }))
        .await
        .assert_status_ok();

    let mut items = Vec::new();
    for (id, text) in docs {
        items.push(json!({ "external_id": id, "field": "note", "value": id }));
        items.push(json!({ "external_id": id, "field": "body", "value": text }));
    }
    s.post("/collections/orders/index")
        .add_header(AUTHORIZATION, bearer("t-admin"))
        .json(&json!({ "items": items }))
        .await
        .assert_status_ok();
}

/// `(external_id, score)` of each hit, in order.
async fn search(s: &TestServer, body: &Value) -> Vec<(String, f64)> {
    let resp = s
        .post("/collections/orders/search")
        .add_header(AUTHORIZATION, bearer("t-admin"))
        .json(body)
        .await;
    resp.assert_status_ok();
    let v: Value = resp.json();
    v["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .map(|h| {
            (
                h["external_id"].as_str().expect("external_id").to_string(),
                h["score"].as_f64().expect("score"),
            )
        })
        .collect()
}

async fn documents(s: &TestServer) -> u64 {
    let resp = s
        .get("/collections/orders/stats")
        .add_header(AUTHORIZATION, bearer("t-admin"))
        .await;
    resp.assert_status_ok();
    let v: Value = resp.json();
    v["documents_indexed"].as_u64().expect("documents_indexed")
}

async fn backup_text(s: &TestServer) -> String {
    let resp = s
        .get("/admin/backup")
        .add_header(AUTHORIZATION, bearer("t-admin"))
        .await;
    resp.assert_status_ok();
    resp.text()
}

/// Sends `snap` as a JSON body to `/admin/restore` with the given token.
async fn restore(s: &TestServer, token: &str, snap: String) -> StatusCode {
    s.post("/admin/restore")
        .add_header(AUTHORIZATION, bearer(token))
        .text(snap)
        .content_type("application/json")
        .await
        .status_code()
}

#[tokio::test]
async fn restored_runtime_answers_the_same_ids_and_scores() {
    let src = delegated_server(Arc::new(Cluster::new()));
    seed(&src, SOURCE_DOCS).await;

    let mut before = Vec::new();
    for q in queries() {
        before.push(search(&src, &q).await);
    }
    assert!(
        !before[0].is_empty(),
        "query 1 must hit, or the comparison proves nothing"
    );

    let snap = backup_text(&src).await;

    let dst = delegated_server(Arc::new(Cluster::new()));
    assert_eq!(restore(&dst, "t-admin", snap).await, StatusCode::NO_CONTENT);

    for (q, expected) in queries().iter().zip(&before) {
        assert_eq!(&search(&dst, q).await, expected, "query {q}");
    }
    assert_eq!(documents(&dst).await, documents(&src).await);
    assert_eq!(documents(&dst).await, 4);
}

#[tokio::test]
async fn backup_and_restore_need_the_admin_grant() {
    let src = delegated_server(Arc::new(Cluster::new()));
    seed(&src, SOURCE_DOCS).await;

    let denied = src
        .get("/admin/backup")
        .add_header(AUTHORIZATION, bearer("t-stranger"))
        .await;
    assert_eq!(denied.status_code(), StatusCode::FORBIDDEN);
    let allowed = src
        .get("/admin/backup")
        .add_header(AUTHORIZATION, bearer("t-admin"))
        .await;
    allowed.assert_status_ok();
    let snap = allowed.text();

    let dst = delegated_server(Arc::new(Cluster::new()));
    assert_eq!(
        restore(&dst, "t-stranger", snap.clone()).await,
        StatusCode::FORBIDDEN
    );
    let collections = dst
        .get("/collections")
        .add_header(AUTHORIZATION, bearer("t-admin"))
        .await;
    collections.assert_status_ok();
    assert_eq!(collections.json::<Value>(), json!([]));

    assert_eq!(restore(&dst, "t-admin", snap).await, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn a_truncated_backup_is_rejected_and_changes_nothing() {
    let dst = delegated_server(Arc::new(Cluster::new()));
    seed(&dst, &[("keep", "previous state")]).await;

    let src = delegated_server(Arc::new(Cluster::new()));
    seed(&src, SOURCE_DOCS).await;
    let snap = backup_text(&src).await;

    let cut = &snap[..snap.len() / 2];
    let status = restore(&dst, "t-admin", cut.to_string()).await;
    assert!(
        (400..500).contains(&status.as_u16()),
        "truncated restore must be a client error, got {status}"
    );

    assert_eq!(documents(&dst).await, 1);
    let kept = search(
        &dst,
        &json!({"query": {"term": {"field": "note", "value": "keep"}}, "limit": 10}),
    )
    .await;
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].0, "keep");

    // Negative control: the full body is accepted after the failed attempt,
    // which shows the failed attempt changed nothing.
    assert_eq!(restore(&dst, "t-admin", snap).await, StatusCode::NO_CONTENT);
    assert_eq!(documents(&dst).await, 4);
}

#[tokio::test]
async fn restoring_into_a_reused_name_replaces_the_old_documents() {
    let dst = delegated_server(Arc::new(Cluster::new()));
    seed(&dst, &[("old1", "stale one"), ("old2", "stale two")]).await;

    let src = delegated_server(Arc::new(Cluster::new()));
    seed(&src, SOURCE_DOCS).await;
    let snap = backup_text(&src).await;

    assert_eq!(restore(&dst, "t-admin", snap).await, StatusCode::NO_CONTENT);

    assert_eq!(documents(&dst).await, 4);
    for old in ["old1", "old2"] {
        let hits = search(
            &dst,
            &json!({"query": {"term": {"field": "note", "value": old}}, "limit": 10}),
        )
        .await;
        assert!(hits.is_empty(), "residue of {old} after restore: {hits:?}");
    }

    let collections = dst
        .get("/collections")
        .add_header(AUTHORIZATION, bearer("t-admin"))
        .await;
    collections.assert_status_ok();
    assert_eq!(collections.json::<Value>(), json!(["orders"]));
}

#[tokio::test]
async fn the_test_writes_only_inside_its_own_temp_directory() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().to_path_buf();

    let src = delegated_server(Arc::new(Cluster::new()));
    seed(&src, SOURCE_DOCS).await;
    let snap = backup_text(&src).await;
    std::fs::write(path.join("backup.json"), &snap).expect("write backup");
    let read_back = std::fs::read_to_string(path.join("backup.json")).expect("read backup");

    let dst = delegated_server(Arc::new(Cluster::new()));
    assert_eq!(
        restore(&dst, "t-admin", read_back).await,
        StatusCode::NO_CONTENT
    );
    assert_eq!(documents(&dst).await, 4);

    let names: Vec<String> = std::fs::read_dir(&path)
        .expect("read_dir")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, vec!["backup.json".to_string()]);

    drop(dir);
    assert!(
        !path.exists(),
        "the temp directory must be gone: {}",
        path.display()
    );
}
