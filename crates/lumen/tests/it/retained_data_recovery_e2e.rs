//! Retained-data recovery: back up a runtime and restore the backup into a
//! fresh runtime that reuses the collection name, under delegated auth.
//!
//! Five proofs, each on its own pair of servers:
//!
//! 1. the restored runtime answers the same ids and scores for three queries;
//! 2. `GET /admin/backup` and `POST /admin/restore` need the admin grant;
//! 3. a truncated backup is rejected and leaves the target unchanged;
//! 4. restoring into a reused name replaces the old documents;
//! 5. the test writes only inside its own temporary directory.
//!
//! Every server runs through the real router with a scripted `ReviewBackend`
//! standing in for kube-apiserver. The grant model follows
//! `authz_matrix_e2e.rs`; a test file cannot import from another test module,
//! so the helpers are copied here.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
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

const SOURCE_DOCS: [(&str, &str); 4] = [
    ("a", "rust engineer in taipei"),
    ("b", "rust database engineer"),
    ("c", "go engineer in berlin"),
    ("d", "python data scientist"),
];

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
        // The instance admin grant that `/admin/backup` and `/admin/restore`
        // check (`ensure_admin(Role::Admin)`, verb `delete`).
        cluster.grant(ADMIN, ADMIN_RESOURCE, None, "delete");
        // The stranger is a real ServiceAccount with collection grants and no
        // admin grant, so its 403 can only come from the admin check.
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

fn delegated_server() -> TestServer {
    let engine = Arc::new(Engine::new());
    let verifier = Arc::new(
        LumenVerifier::delegated(NAMESPACE, Arc::new(Cluster::new())).expect("delegated verifier"),
    );
    let state =
        AppState::new(engine, Arc::new(AuthConfig::required_in(NAMESPACE))).with_verifier(verifier);
    TestServer::new(router(state)).expect("server")
}

fn bearer(token: &str) -> String {
    format!("Bearer {token}")
}

/// Create the collection and index each `(id, text)` as two items: the
/// keyword `note` (the id, so a term query finds it) and the text `body`.
async fn seed(s: &TestServer, docs: &[(&str, &str)]) {
    s.put("/collections/orders")
        .add_header("authorization", bearer("t-admin"))
        .json(&json!({
            "fields": { "note": { "type": "keyword" }, "body": { "type": "text" } }
        }))
        .await
        .assert_status_ok();

    let items: Vec<Value> = docs
        .iter()
        .flat_map(|(id, text)| {
            [
                json!({ "external_id": id, "field": "note", "value": id }),
                json!({ "external_id": id, "field": "body", "value": text }),
            ]
        })
        .collect();
    s.post("/collections/orders/index")
        .add_header("authorization", bearer("t-admin"))
        .json(&json!({ "items": items }))
        .await
        .assert_status_ok();
}

/// Ids and scores of the hits, in the order the server returns them.
async fn search(s: &TestServer, body: &Value) -> Vec<(String, f64)> {
    let r = s
        .post("/collections/orders/search")
        .add_header("authorization", bearer("t-admin"))
        .json(body)
        .await;
    r.assert_status_ok();
    let v: Value = r.json();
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
    let r = s
        .get("/collections/orders/stats")
        .add_header("authorization", bearer("t-admin"))
        .await;
    r.assert_status_ok();
    let v: Value = r.json();
    v["documents_indexed"].as_u64().expect("documents_indexed")
}

async fn backup_text(s: &TestServer) -> String {
    let r = s
        .get("/admin/backup")
        .add_header("authorization", bearer("t-admin"))
        .await;
    r.assert_status_ok();
    r.text()
}

async fn restore(s: &TestServer, token: &str, body: String) -> u16 {
    s.post("/admin/restore")
        .add_header("authorization", bearer(token))
        .text(body)
        .content_type("application/json")
        .await
        .status_code()
        .as_u16()
}

fn queries() -> Vec<Value> {
    vec![
        json!({ "query": { "match": { "field": "body", "text": "rust" } }, "limit": 10 }),
        json!({ "query": { "match": { "field": "body", "text": "engineer" } }, "limit": 10 }),
        json!({ "query": { "term": { "field": "note", "value": "c" } }, "limit": 10 }),
    ]
}

#[tokio::test]
async fn restored_runtime_answers_the_same_ids_and_scores() {
    let src = delegated_server();
    seed(&src, &SOURCE_DOCS).await;

    let queries = queries();
    let mut before = Vec::new();
    for q in &queries {
        before.push(search(&src, q).await);
    }
    assert!(
        !before[0].is_empty(),
        "query 1 must hit, or the comparison proves nothing"
    );
    let snap = backup_text(&src).await;

    let dst = delegated_server();
    assert_eq!(restore(&dst, "t-admin", snap).await, 204);

    for (q, expected) in queries.iter().zip(&before) {
        assert_eq!(
            &search(&dst, q).await,
            expected,
            "query {q} differs after restore"
        );
    }
    assert_eq!(documents(&dst).await, documents(&src).await);
    assert_eq!(documents(&dst).await, 4);
}

#[tokio::test]
async fn backup_and_restore_need_the_admin_grant() {
    let src = delegated_server();
    seed(&src, &SOURCE_DOCS).await;

    let denied = src
        .get("/admin/backup")
        .add_header("authorization", bearer("t-stranger"))
        .await;
    assert_eq!(denied.status_code().as_u16(), 403);
    let snap = backup_text(&src).await;

    let dst = delegated_server();
    assert_eq!(restore(&dst, "t-stranger", snap.clone()).await, 403);
    let listed: Value = dst
        .get("/collections")
        .add_header("authorization", bearer("t-admin"))
        .await
        .json();
    assert_eq!(listed, json!([]), "a denied restore must change nothing");

    assert_eq!(restore(&dst, "t-admin", snap).await, 204);
}

#[tokio::test]
async fn a_truncated_backup_is_rejected_and_changes_nothing() {
    let src = delegated_server();
    seed(&src, &SOURCE_DOCS).await;
    let snap = backup_text(&src).await;

    let dst = delegated_server();
    seed(&dst, &[("keep", "previous state")]).await;

    let cut = &snap[..snap.len() / 2];
    let status = restore(&dst, "t-admin", cut.to_string()).await;
    assert!(
        (400..500).contains(&status),
        "a truncated backup must be a client error, got {status}"
    );

    assert_eq!(documents(&dst).await, 1);
    let kept = search(
        &dst,
        &json!({ "query": { "term": { "field": "note", "value": "keep" } }, "limit": 10 }),
    )
    .await;
    assert_eq!(kept.len(), 1, "the previous state must still answer");
    assert_eq!(kept[0].0, "keep");

    // Negative control: the full backup still restores after the failed one,
    // so the first attempt did not leave the target in a broken state.
    assert_eq!(restore(&dst, "t-admin", snap).await, 204);
    assert_eq!(documents(&dst).await, 4);
}

#[tokio::test]
async fn restoring_into_a_reused_name_replaces_the_old_documents() {
    let src = delegated_server();
    seed(&src, &SOURCE_DOCS).await;
    let snap = backup_text(&src).await;

    let dst = delegated_server();
    seed(&dst, &[("old1", "stale one"), ("old2", "stale two")]).await;

    assert_eq!(restore(&dst, "t-admin", snap).await, 204);
    assert_eq!(documents(&dst).await, 4);

    for old in ["old1", "old2"] {
        let hits = search(
            &dst,
            &json!({ "query": { "term": { "field": "note", "value": old } }, "limit": 10 }),
        )
        .await;
        assert!(hits.is_empty(), "{old} must be gone after the restore");
    }

    let listed: Value = dst
        .get("/collections")
        .add_header("authorization", bearer("t-admin"))
        .await
        .json();
    assert_eq!(listed, json!(["orders"]));
}

#[tokio::test]
async fn the_test_writes_only_inside_its_own_temp_directory() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().to_path_buf();

    let src = delegated_server();
    seed(&src, &SOURCE_DOCS).await;
    let file = path.join("backup.json");
    std::fs::write(&file, backup_text(&src).await).expect("write backup");
    let snap = std::fs::read_to_string(&file).expect("read backup");

    let dst = delegated_server();
    assert_eq!(restore(&dst, "t-admin", snap).await, 204);
    assert_eq!(documents(&dst).await, 4);

    let names: Vec<String> = std::fs::read_dir(&path)
        .expect("read temp dir")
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
