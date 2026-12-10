// CODEGEN-BEGIN
//! Authorization matrix (TEST-STRATEGY security gate) over delegated auth (#2869).
//!
//! Every check runs through the real router with a scripted `ReviewBackend`
//! standing in for kube-apiserver, so what is under test is the whole path a
//! request actually takes: middleware authenticates once, the handler asks
//! `SubjectAccessReview` about the operation it is about to perform.
//!
//! The matrix has three columns, and each one catches a different hole:
//!
//! - **401** — no credential, and a credential kube-apiserver verified but that
//!   is not a ServiceAccount (a Google user, a GSA). Those principals
//!   authenticate to the apiserver, never to Lumen.
//! - **403** — an authenticated ServiceAccount without the grant for *that*
//!   operation. This column is per-verb on purpose: `delete` does not imply
//!   `get`, because RBAC has no such hierarchy and neither does Lumen.
//! - **2xx** — the same endpoint with exactly its own grant, so the 403 column
//!   cannot pass by accident on a route that is simply broken.
//!
//! The runtime grant is the gate: a route first needs `use` on the serving
//! runtime, and then the handler asks for its own verb grant. So an identity
//! with only the runtime grant is denied on every row.
//!
//! Plus the two cases that are neither: a collection listing is *filtered*, not
//! denied, and an apiserver that cannot answer yields 503 — never 200, never a
//! 403 that would look like a settled policy decision.
//!
//! ## Contracts inherited from the retired EC shells
//!
//! These 2 sentences were the whole of the `// Contract:` comment in 2 AW-EC shells
//! under `e2e/`, each of which ran `cargo test -p lumen --test
//! authz_matrix_e2e` in a subprocess and asserted the child's exit status. `cargo test
//! -p lumen` already runs this target directly, so the shells added a second, nested
//! run and nothing else. They were deleted on 2026-08-20 with the EC machinery they
//! belonged to, and the sentence is the only thing they held that nothing else did.
//! Each line below is prefixed with the EC id its shell was filed under.
//!
//! - `lumen-claim-security-rbac-matrix` — Every serving route is exercised twice - it
//!   answers on an open server and returns 401 under LUMEN_AUTH=required - so a route
//!   that silently disappeared cannot pass as a protected one; index size and result
//!   pages stay bounded. (#2871 removed the role dimension; it returns with
//!   SubjectAccessReview.)
//! - `lumen-security-hardening-access-control` — FILTERING: under LUMEN_AUTH=required a
//!   search over any collection is refused with 401 and returns no rows, so no result
//!   reaches an unidentified caller. (#2871 removed the 403 read-scope column; it
//!   returns with SubjectAccessReview.)

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum_test::TestServer;
use serde_json::{json, Value};

use lumen::api::{router, AppState, ANONYMOUS_ROUTES};
use lumen::auth::{
    AuthConfig, LumenVerifier, ADMIN_RESOURCE, API_GROUP, AUDIENCE, COLLECTIONS_RESOURCE,
    RUNTIMES_RESOURCE, RUNTIME_VERB,
};
use lumen::storage::Engine;
use service_auth::k8s::{
    AccessReviewOutcome, CachePolicy, DelegatedAuthConfig, DelegatedAuthenticator,
    ResourceAttributes, ReviewBackend, ReviewError, ReviewedIdentity, TokenReviewOutcome,
};

const NAMESPACE: &str = "serving";
const COLLECTION: &str = "users";
const RUNTIME: &str = "lumen-test";
const RUNTIME_ONLY: &str = "system:serviceaccount:serving:lumen-runtime-only";
const USER: &str = "system:serviceaccount:serving:lumen-user";
const OTHER: &str = "system:serviceaccount:serving:lumen-other";
const LEGACY: &str = "system:serviceaccount:serving:lumen-legacy";
const OTHER_RUNTIME: &str = "lumen-other";

const ADMIN: &str = "system:serviceaccount:serving:lumen-admin";
const WRITER: &str = "system:serviceaccount:serving:lumen-writer";
const READER: &str = "system:serviceaccount:serving:lumen-reader";
/// A ServiceAccount kube-apiserver knows and Lumen grants nothing to.
const STRANGER: &str = "system:serviceaccount:serving:lumen-stranger";
/// A human kube-apiserver authenticates. Never a Lumen caller.
const GOOGLE_USER: &str = "alice@example.com";

/// A scripted apiserver: a token table, an explicit grant list, and a switch
/// for the outage case.
struct Cluster {
    tokens: HashMap<&'static str, &'static str>,
    /// `(username, resource, name, verb)` — the exact tuple a
    /// `SubjectAccessReview` would be asked about.
    grants: HashSet<(String, String, Option<String>, String)>,
    access_reachable: bool,
    asked: Mutex<Vec<ResourceAttributes>>,
}

impl Cluster {
    fn new() -> Self {
        let tokens = HashMap::from([
            ("t-admin", ADMIN),
            ("t-writer", WRITER),
            ("t-reader", READER),
            ("t-stranger", STRANGER),
            ("t-google", GOOGLE_USER),
            ("t-runtime-only", RUNTIME_ONLY),
            ("t-user", USER),
            ("t-other", OTHER),
            ("t-legacy", LEGACY),
        ]);
        let mut cluster = Self {
            tokens,
            grants: HashSet::new(),
            access_reachable: true,
            asked: Mutex::new(Vec::new()),
        };
        // One grant per (identity, verb) — deliberately not a hierarchy.
        cluster.grant(ADMIN, COLLECTIONS_RESOURCE, Some(COLLECTION), "delete");
        cluster.grant(ADMIN, ADMIN_RESOURCE, None, "delete");
        cluster.grant(WRITER, COLLECTIONS_RESOURCE, Some(COLLECTION), "update");
        cluster.grant(READER, COLLECTIONS_RESOURCE, Some(COLLECTION), "get");
        cluster.grant(ADMIN, RUNTIMES_RESOURCE, Some(RUNTIME), RUNTIME_VERB);
        cluster.grant(WRITER, RUNTIMES_RESOURCE, Some(RUNTIME), RUNTIME_VERB);
        cluster.grant(READER, RUNTIMES_RESOURCE, Some(RUNTIME), RUNTIME_VERB);
        cluster.grant(RUNTIME_ONLY, RUNTIMES_RESOURCE, Some(RUNTIME), RUNTIME_VERB);
        // The caller of the success column: the runtime grant plus the verb
        // grants that the handlers ask for.
        cluster.grant(USER, RUNTIMES_RESOURCE, Some(RUNTIME), RUNTIME_VERB);
        for verb in ["get", "update", "delete"] {
            cluster.grant(USER, COLLECTIONS_RESOURCE, Some(COLLECTION), verb);
            cluster.grant(OTHER, COLLECTIONS_RESOURCE, Some(COLLECTION), verb);
            cluster.grant(LEGACY, COLLECTIONS_RESOURCE, Some(COLLECTION), verb);
        }
        cluster.grant(USER, ADMIN_RESOURCE, None, "delete");
        cluster.grant(OTHER, ADMIN_RESOURCE, None, "delete");
        cluster.grant(LEGACY, ADMIN_RESOURCE, None, "delete");
        // A runtime grant for a different name does not open this runtime.
        cluster.grant(OTHER, RUNTIMES_RESOURCE, Some(OTHER_RUNTIME), RUNTIME_VERB);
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

    fn unreachable_authorizer(mut self) -> Self {
        self.access_reachable = false;
        self
    }

    fn asked(&self) -> Vec<ResourceAttributes> {
        self.asked.lock().expect("asked").clone()
    }

    fn reset(&self) {
        self.asked.lock().expect("asked").clear();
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
        self.asked.lock().expect("asked").push(attributes.clone());
        if !self.access_reachable {
            return Err(ReviewError::Transport("apiserver unreachable".into()));
        }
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
    let state = AppState::new(
        engine,
        Arc::new(AuthConfig::required_in(NAMESPACE).with_runtime(RUNTIME)),
    )
    .with_verifier(verifier);
    TestServer::new(router(state)).expect("server")
}

/// One row of the matrix: the endpoint, and the single identity whose grant
/// covers it.
struct Row {
    method: &'static str,
    path: &'static str,
    body: Option<Value>,
    /// The token that must succeed. Every other ServiceAccount must be 403.
    allowed: &'static str,
}

/// Ordered on purpose: the collection is created, written, read, then dropped,
/// so every row runs against a server where the row before it succeeded.
fn rows() -> Vec<Row> {
    let schema = json!({ "fields": { "email": { "type": "keyword" } } });
    let index = json!({ "items": [{ "external_id": "u1", "field": "email", "value": "a@x.com" }] });
    let search =
        json!({ "query": { "term": { "field": "email", "value": "a@x.com" } }, "limit": 5 });
    vec![
        Row {
            method: "PUT",
            path: "/collections/users",
            body: Some(schema),
            allowed: "t-admin",
        },
        Row {
            method: "POST",
            path: "/collections/users/index",
            body: Some(index),
            allowed: "t-writer",
        },
        Row {
            method: "POST",
            path: "/collections/users/search",
            body: Some(search),
            allowed: "t-reader",
        },
        Row {
            method: "GET",
            path: "/collections/users/stats",
            body: None,
            allowed: "t-reader",
        },
        Row {
            method: "DELETE",
            path: "/collections/users",
            body: None,
            allowed: "t-admin",
        },
    ]
}

async fn status(s: &TestServer, row: &Row, token: Option<&str>) -> u16 {
    let mut r = match row.method {
        "GET" => s.get(row.path),
        "PUT" => s.put(row.path),
        "POST" => s.post(row.path),
        "DELETE" => s.delete(row.path),
        other => panic!("unhandled method {other}"),
    };
    if let Some(b) = &row.body {
        r = r.json(b);
    }
    if let Some(t) = token {
        r = r.add_header("authorization", format!("Bearer {t}"));
    }
    r.await.status_code().as_u16()
}

fn delegated_metric(body: &str, name: &str) -> u64 {
    let prefix = format!("{name} ");
    let samples: Vec<_> = body
        .lines()
        .filter(|line| line.starts_with(&prefix))
        .collect();
    assert_eq!(
        samples.len(),
        1,
        "{name} must have exactly one bare sample in:\n{body}"
    );
    assert!(
        !body
            .lines()
            .any(|line| line.starts_with(&format!("{name}{{"))),
        "{name} must not be labeled in:\n{body}"
    );
    samples[0]
        .strip_prefix(&prefix)
        .expect("sample has the metric prefix")
        .parse()
        .unwrap_or_else(|error| panic!("{name} sample is not an integer: {error}; body:\n{body}"))
}

/// Delegated counters must use the same probe router as the public `/metrics`
/// endpoint. This checks the zero samples before requests and both authorization
/// outcomes after requests, so it fails if the router drops verifier metrics.
#[tokio::test]
async fn delegated_metrics_are_exposed_by_the_actual_router() {
    let s = delegated_server(Arc::new(Cluster::new()));
    let before = s.get("/metrics").await;
    before.assert_status_ok();
    let before = before.text();
    for name in [
        "delegated_auth_token_reviews_total",
        "delegated_auth_access_reviews_total",
        "delegated_auth_allowed_total",
        "delegated_auth_denied_total",
    ] {
        assert_eq!(
            delegated_metric(&before, name),
            0,
            "{name} must start at zero"
        );
    }

    assert_eq!(
        s.get("/collections/users/stats")
            .add_header("authorization", "Bearer t-reader")
            .await
            .status_code()
            .as_u16(),
        404,
        "the granted reader reaches the handler even when the collection is absent"
    );
    assert_eq!(
        s.get("/collections/users/stats")
            .add_header("authorization", "Bearer t-stranger")
            .await
            .status_code()
            .as_u16(),
        403,
        "the ungranted ServiceAccount is denied by the real router"
    );

    let after = s.get("/metrics").await;
    after.assert_status_ok();
    let after = after.text();
    for (name, expected) in [
        ("delegated_auth_token_reviews_total", 2),
        ("delegated_auth_access_reviews_total", 3),
        ("delegated_auth_allowed_total", 2),
        ("delegated_auth_denied_total", 1),
    ] {
        assert_eq!(
            delegated_metric(&after, name),
            expected,
            "{name} must reflect the routed allowed and denied requests"
        );
    }
}

/// The whole matrix in one pass: for every endpoint, the three identities that
/// hold a *different* verb are denied, and only the one holding this
/// endpoint's verb gets through.
///
/// The denials run before the success so the 403s are answered by a server in
/// the same state the success will see — a 403 that only happened because the
/// collection did not exist yet would prove nothing.
#[tokio::test]
async fn each_endpoint_admits_exactly_its_own_grant_and_denies_every_other() {
    let cluster = Arc::new(Cluster::new());
    let s = delegated_server(cluster.clone());

    for row in rows() {
        for token in [
            "t-admin",
            "t-writer",
            "t-reader",
            "t-stranger",
            "t-runtime-only",
        ] {
            if token == row.allowed {
                continue;
            }
            assert_eq!(
                status(&s, &row, Some(token)).await,
                403,
                "{} {} must deny {token}: no RoleBinding grants it that verb",
                row.method,
                row.path
            );
        }
        let code = status(&s, &row, Some(row.allowed)).await;
        assert!(
            (200..300).contains(&code),
            "{} {} with its own grant returned {code}",
            row.method,
            row.path
        );
    }
}

/// The runtime check covers every protected route, including the diagnostic
/// `/debug/cluster`, while the four probe routes stay open.
#[tokio::test]
async fn the_runtime_gate_covers_debug_cluster_and_leaves_the_probe_routes_open() {
    let s = delegated_server(Arc::new(Cluster::new()));

    assert_eq!(
        s.get("/debug/cluster")
            .add_header("authorization", "Bearer t-stranger")
            .await
            .status_code()
            .as_u16(),
        403,
        "/debug/cluster must be denied to a ServiceAccount with no runtime grant"
    );
    let gated = s
        .get("/debug/cluster")
        .add_header("authorization", "Bearer t-runtime-only")
        .await
        .status_code()
        .as_u16();
    assert!(
        gated != 401 && gated != 403,
        "/debug/cluster with the runtime grant must pass the gate, got {gated}"
    );

    for path in ["/healthz", "/readyz", "/version"] {
        let code = s.get(path).await.status_code().as_u16();
        assert!(
            (200..300).contains(&code),
            "{path} is an anonymous route and must answer without a token, got {code}"
        );
    }
}

/// The 401 column. Both cases are "not an accepted identity", and keeping them
/// distinct from 403 matters: a 403 would tell a caller their credential was
/// accepted and merely under-privileged.
#[tokio::test]
async fn unauthenticated_and_non_serviceaccount_callers_are_401_not_403() {
    let cluster = Arc::new(Cluster::new());
    let s = delegated_server(cluster.clone());

    for row in rows() {
        assert_eq!(
            status(&s, &row, None).await,
            401,
            "{} {} with no credential",
            row.method,
            row.path
        );
        assert_eq!(
            status(&s, &row, Some("t-unknown")).await,
            401,
            "{} {} with a token the apiserver does not know",
            row.method,
            row.path
        );
        assert_eq!(
            status(&s, &row, Some("t-google")).await,
            401,
            "{} {} with a Google user the apiserver *did* authenticate",
            row.method,
            row.path
        );
    }

    assert!(
        cluster.asked().is_empty(),
        "a rejected identity must never reach SubjectAccessReview: {:?}",
        cluster.asked()
    );
}

/// Listing is filtered, not denied: a caller sees the collections it may read
/// and no others, and never a 403 for the ones it may not.
#[tokio::test]
async fn the_collection_listing_is_filtered_per_caller() {
    let cluster = Arc::new(Cluster::new());
    let s = delegated_server(cluster.clone());

    s.put("/collections/users")
        .add_header("authorization", "Bearer t-admin")
        .json(&json!({ "fields": { "email": { "type": "keyword" } } }))
        .await
        .assert_status_ok();

    let listed: Value = s
        .get("/collections")
        .add_header("authorization", "Bearer t-reader")
        .await
        .json();
    assert_eq!(
        listed,
        json!(["users"]),
        "a reader with `get` on `users` should see exactly it"
    );

    let listed: Value = s
        .get("/collections")
        .add_header("authorization", "Bearer t-runtime-only")
        .await
        .json();
    assert_eq!(
        listed,
        json!([]),
        "a ServiceAccount with the runtime grant and no collection grant sees an empty list, not a 403"
    );
    assert_eq!(
        s.get("/collections")
            .add_header("authorization", "Bearer t-stranger")
            .await
            .status_code()
            .as_u16(),
        403,
        "a ServiceAccount with no runtime grant is denied by the runtime gate"
    );
}

/// An apiserver that cannot answer is 503. Never 200 — that would be a
/// fail-open — and never 403, which would report a policy decision nobody made.
#[tokio::test]
async fn an_authorization_outage_is_503() {
    let cluster = Arc::new(Cluster::new().unreachable_authorizer());
    let s = delegated_server(cluster);

    for row in rows() {
        assert_eq!(
            status(&s, &row, Some(row.allowed)).await,
            503,
            "{} {} during an apiserver outage",
            row.method,
            row.path
        );
    }
}

/// What a row's status must be for the identity that the row is about.
#[derive(Clone, Copy)]
enum Success {
    /// Status in `200..300`.
    TwoXx,
    /// The handler ran: the status is none of 401, 403 and 503.
    Reached,
}

/// One row of the route matrix: any route of `router_with_admission`.
struct RouteRow {
    method: &'static str,
    path: &'static str,
    body: Option<Value>,
    success: Success,
}

fn route_row(
    method: &'static str,
    path: &'static str,
    body: Option<Value>,
    success: Success,
) -> RouteRow {
    RouteRow {
        method,
        path,
        body,
        success,
    }
}

/// Every route of `router_with_admission`, in order: `users` is created first
/// and dropped last, so each row runs against the state the rows before it left.
fn route_rows() -> Vec<RouteRow> {
    use Success::{Reached, TwoXx};
    let schema = json!({ "fields": { "email": { "type": "keyword" } } });
    let index = json!({ "items": [{ "external_id": "u1", "field": "email", "value": "a@x.com" }] });
    let search =
        json!({ "query": { "term": { "field": "email", "value": "a@x.com" } }, "limit": 5 });
    let empty = || Some(json!({}));
    vec![
        route_row("PUT", "/collections/users", Some(schema), TwoXx),
        route_row("GET", "/collections", None, TwoXx),
        route_row("POST", "/collections/users/index", Some(index), Reached),
        route_row("POST", "/collections/users/docs:merge", empty(), Reached),
        route_row("PUT", "/collections/users/docs:replace", empty(), Reached),
        route_row("PUT", "/collections/users/docs/u1", empty(), Reached),
        route_row("DELETE", "/collections/users/docs/u1", None, Reached),
        route_row("POST", "/collections/users/docs:truncate", empty(), Reached),
        route_row("POST", "/collections/users/docs:unindex", empty(), Reached),
        route_row("DELETE", "/collections/users/index/u1", None, Reached),
        route_row("POST", "/collections/users/search", Some(search), Reached),
        route_row("POST", "/collections/users/search:all", empty(), Reached),
        route_row("POST", "/collections:search", empty(), Reached),
        route_row("POST", "/collections/users/duplicates", empty(), Reached),
        route_row("GET", "/collections/users/stats", None, Reached),
        route_row("DELETE", "/collections/users/fields/email", None, Reached),
        route_row(
            "POST",
            "/collections/users/reindex/stream",
            empty(),
            Reached,
        ),
        route_row("GET", "/admin/backup", None, Reached),
        route_row("POST", "/admin/backup/local", empty(), Reached),
        route_row("POST", "/admin/backup:scoped", empty(), Reached),
        route_row("POST", "/admin/restore", empty(), Reached),
        route_row("POST", "/admin/reshard:apply", empty(), Reached),
        route_row("POST", "/admin/reshard:prune", empty(), Reached),
        route_row("POST", "/admin/reshard:evict", empty(), Reached),
        route_row("POST", "/admin/reshard:fence", empty(), Reached),
        route_row("POST", "/admin/checkpoint", empty(), Reached),
        route_row("POST", "/admin/restart:seal-hnsw-cache", empty(), Reached),
        route_row("GET", "/debug/cluster", None, TwoXx),
        route_row("GET", "/openapi.json", None, TwoXx),
        route_row("GET", "/docs", None, Reached),
        route_row("DELETE", "/collections/users", None, Reached),
    ]
}

async fn route_status(s: &TestServer, row: &RouteRow, token: Option<&str>) -> u16 {
    let mut r = match row.method {
        "GET" => s.get(row.path),
        "PUT" => s.put(row.path),
        "POST" => s.post(row.path),
        "DELETE" => s.delete(row.path),
        other => panic!("unhandled method {other}"),
    };
    if let Some(b) = &row.body {
        r = r.json(b);
    }
    if let Some(t) = token {
        r = r.add_header("authorization", format!("Bearer {t}"));
    }
    r.await.status_code().as_u16()
}

/// The 401 column over every route: no credential, an unknown token, and a
/// Google user that the apiserver authenticated but Lumen does not accept.
#[tokio::test]
async fn every_route_is_401_without_an_accepted_identity() {
    let cluster = Arc::new(Cluster::new());
    let s = delegated_server(cluster.clone());

    for row in route_rows() {
        assert_eq!(
            route_status(&s, &row, None).await,
            401,
            "{} {} with no credential",
            row.method,
            row.path
        );
        assert_eq!(
            route_status(&s, &row, Some("t-unknown")).await,
            401,
            "{} {} with a token the apiserver does not know",
            row.method,
            row.path
        );
        assert_eq!(
            route_status(&s, &row, Some("t-google")).await,
            401,
            "{} {} with a Google user",
            row.method,
            row.path
        );
    }
    assert!(
        cluster.asked().is_empty(),
        "a rejected identity must never reach SubjectAccessReview: {:?}",
        cluster.asked()
    );
}

/// The 403 column over every route: a ServiceAccount with no runtime grant, one
/// with a grant for a different runtime name, and one with only the legacy
/// verb grants.
#[tokio::test]
async fn every_route_is_403_without_the_runtime_grant() {
    let s = delegated_server(Arc::new(Cluster::new()));

    for row in route_rows() {
        for token in ["t-stranger", "t-other", "t-legacy"] {
            assert_eq!(
                route_status(&s, &row, Some(token)).await,
                403,
                "{} {} must deny {token} without the runtime grant",
                row.method,
                row.path
            );
        }
    }
}

/// The 2xx column over every route: the caller with the runtime grant and the
/// verb grants meets each row's success. This is the positive side of the 403
/// test above.
#[tokio::test]
async fn t_user_meets_the_success_of_every_route() {
    let rows = route_rows();
    for path in ["/debug/cluster", "/openapi.json", "/docs"] {
        assert!(
            rows.iter().any(|r| r.path == path),
            "{path} must be a row of the matrix"
        );
    }

    let s = delegated_server(Arc::new(Cluster::new()));
    for row in rows {
        let code = route_status(&s, &row, Some("t-user")).await;
        let ok = match row.success {
            Success::TwoXx => (200..300).contains(&code),
            Success::Reached => !matches!(code, 401 | 403 | 503),
        };
        let expected = match row.success {
            Success::TwoXx => "2xx",
            Success::Reached => "reached (not 401, 403 or 503)",
        };
        assert!(
            ok,
            "{} {} for t-user: expected {expected}, got {code}",
            row.method, row.path
        );
    }
}

/// The 503 column over every route: an apiserver that cannot answer is 503 for
/// the caller that would otherwise succeed.
#[tokio::test]
async fn every_route_is_503_when_the_apiserver_cannot_answer() {
    let s = delegated_server(Arc::new(Cluster::new().unreachable_authorizer()));

    for row in route_rows() {
        assert_eq!(
            route_status(&s, &row, Some("t-user")).await,
            503,
            "{} {} during an apiserver outage",
            row.method,
            row.path
        );
    }
}

/// A delegated server with no review cache: every request asks the apiserver,
/// so the test sees the reviews that one request needs. Pattern: `serving_fleet`
/// in `control_plane_identity_e2e.rs`.
fn uncached_server(cluster: Arc<Cluster>) -> TestServer {
    let config = DelegatedAuthConfig::new(vec![AUDIENCE.to_string()])
        .expect("audience")
        .with_cache_policy(
            CachePolicy::default()
                .with_allow_ttl(Duration::ZERO)
                .with_deny_ttl(Duration::ZERO)
                .with_stale_window(Duration::ZERO),
        );
    let verifier = Arc::new(LumenVerifier::with_authenticator(
        NAMESPACE,
        Arc::new(DelegatedAuthenticator::new(cluster, config)),
    ));
    let state = AppState::new(
        Arc::new(Engine::new()),
        Arc::new(AuthConfig::required_in(NAMESPACE).with_runtime(RUNTIME)),
    )
    .with_verifier(verifier);
    TestServer::new(router(state)).expect("server")
}

fn in_cluster_server(cluster: Arc<Cluster>) -> TestServer {
    let backend: Arc<dyn ReviewBackend> = cluster;
    let verifier = Arc::new(
        LumenVerifier::delegated_in_cluster(NAMESPACE, backend).expect("in-cluster verifier"),
    );
    let state = AppState::new(
        Arc::new(Engine::new()),
        Arc::new(AuthConfig::in_cluster(NAMESPACE)),
    )
    .with_verifier(verifier);
    TestServer::new(router(state)).expect("server")
}

/// Exactly one `lumenruntimes/use` review per request (the runtime gate); the
/// handler adds its own verb review on the routes that have one (aw#890).
#[tokio::test]
async fn one_runtime_review_is_asked_per_request() {
    let cluster = Arc::new(Cluster::new());
    let s = uncached_server(cluster.clone());

    let schema = json!({ "fields": { "email": { "type": "keyword" } } });
    let setup = route_row("PUT", "/collections/users", Some(schema), Success::TwoXx);
    assert!(
        (200..300).contains(&route_status(&s, &setup, Some("t-user")).await),
        "setup PUT /collections/users as t-user"
    );

    let search =
        json!({ "query": { "term": { "field": "email", "value": "a@x.com" } }, "limit": 5 });
    // (method, path, body, expected total reviews asked for one request)
    let rows: Vec<(&'static str, &'static str, Option<Value>, usize)> = vec![
        ("GET", "/collections", None, 2),
        ("POST", "/collections/users/search", Some(search), 2),
        ("GET", "/admin/backup", None, 2),
        ("GET", "/debug/cluster", None, 1),
        ("DELETE", "/collections/users", None, 2),
    ];
    for (method, path, body, expected_total) in rows {
        let row = route_row(method, path, body, Success::Reached);
        cluster.reset();
        let _ = route_status(&s, &row, Some("t-user")).await;
        let asked = cluster.asked();

        let runtime: Vec<&ResourceAttributes> = asked
            .iter()
            .filter(|a| a.resource == RUNTIMES_RESOURCE)
            .collect();
        assert_eq!(
            runtime.len(),
            1,
            "{method} {path}: runtime reviews asked, got {asked:?}"
        );
        let expected = ResourceAttributes::new(
            API_GROUP,
            NAMESPACE,
            RUNTIMES_RESOURCE,
            Some(RUNTIME.to_string()),
            RUNTIME_VERB,
        );
        assert_eq!(
            format!("{:?}", runtime[0]),
            format!("{expected:?}"),
            "{method} {path}: the runtime review's attributes"
        );
        assert_eq!(
            asked.len(),
            expected_total,
            "{method} {path} asked: {asked:?}"
        );
    }
}

#[tokio::test]
async fn the_anonymous_routes_stay_open_and_are_exactly_the_four() {
    assert_eq!(
        ANONYMOUS_ROUTES,
        &["/healthz", "/readyz", "/metrics", "/version"]
    );
    let cluster = Arc::new(Cluster::new());
    let s = delegated_server(cluster.clone());
    for path in ANONYMOUS_ROUTES {
        let code = s.get(path).await.status_code().as_u16();
        assert_eq!(code, 200, "GET {path} with no token");
    }
    assert!(
        cluster.asked().is_empty(),
        "anonymous routes must not ask a review: {:?}",
        cluster.asked()
    );
}

#[tokio::test]
async fn off_mode_makes_no_review_and_never_401s() {
    let s = TestServer::new(router(AppState::new(
        Arc::new(Engine::new()),
        Arc::new(AuthConfig::open()),
    )))
    .expect("server");
    for path in ["/debug/cluster", "/openapi.json", "/collections"] {
        let code = s.get(path).await.status_code().as_u16();
        assert!(
            (200..300).contains(&code),
            "GET {path} in off mode with no token: {code}"
        );
    }
}

#[tokio::test]
async fn in_cluster_profile_keeps_the_old_per_collection_check() {
    let cluster = Arc::new(Cluster::new());
    let s = in_cluster_server(cluster.clone());

    let schema = json!({ "fields": { "email": { "type": "keyword" } } });
    let setup = route_row("PUT", "/collections/users", Some(schema), Success::TwoXx);
    assert!(
        (200..300).contains(&route_status(&s, &setup, Some("t-user")).await),
        "setup PUT /collections/users as t-user"
    );

    cluster.reset();
    let stats = route_row("GET", "/collections/users/stats", None, Success::TwoXx);
    assert!(
        (200..300).contains(&route_status(&s, &stats, Some("t-user")).await),
        "GET /collections/users/stats as t-user"
    );
    let asked = cluster.asked();
    assert!(
        !asked.iter().any(|a| a.resource == RUNTIMES_RESOURCE),
        "the in-cluster profile has no runtime gate: {asked:?}"
    );
    assert!(
        asked.iter().any(|a| a.resource == COLLECTIONS_RESOURCE
            && a.name == Some("users".to_string())
            && a.verb == "get"),
        "the per-collection get review must be asked: {asked:?}"
    );
}
// CODEGEN-END
