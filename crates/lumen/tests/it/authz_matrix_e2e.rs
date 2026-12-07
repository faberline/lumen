// CODEGEN-BEGIN
//! Authorization matrix (TEST-STRATEGY security gate) over delegated auth (#2869).
//!
//! Every check runs through the real router with a scripted `ReviewBackend`
//! standing in for kube-apiserver, so what is under test is the whole path a
//! request actually takes: the router authenticates once, then one
//! `SubjectAccessReview` decides every protected route.
//!
//! The runtime is the unit of grant: a ServiceAccount either holds
//! `use` on the serving runtime (`lumenruntimes`) or it does not. Routes do not
//! get per-verb grants of their own under managed auth (#488, child 1).
//!
//! The matrix has three columns, and each one catches a different hole:
//!
//! - **401** — no credential, and a credential kube-apiserver verified but that
//!   is not a ServiceAccount (a Google user, a GSA). Those principals
//!   authenticate to the apiserver, never to Lumen.
//! - **403** — an authenticated ServiceAccount without the runtime grant.
//! - **2xx** — the same endpoint with the runtime grant, so the 403 column
//!   cannot pass by accident on a route that is simply broken.
//!
//! Plus the two cases that are neither: an apiserver that cannot answer yields
//! 503 — never 200, never a 403 that would look like a settled policy decision
//! — and the anonymous probe routes stay open while `/debug/cluster` is
//! protected by the same runtime check.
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

use async_trait::async_trait;
use axum_test::TestServer;
use serde_json::{json, Value};

use lumen::api::{router, AppState};
use lumen::auth::{AuthConfig, LumenVerifier, RUNTIMES_RESOURCE, RUNTIME_VERB};
use lumen::storage::Engine;
use service_auth::k8s::{
    AccessReviewOutcome, ResourceAttributes, ReviewBackend, ReviewError, ReviewedIdentity,
    TokenReviewOutcome,
};

const NAMESPACE: &str = "serving";
/// The serving runtime name that `AuthConfig::runtime` is set to. The grant is
/// on this name only.
const RUNTIME: &str = "lumen-test";

/// A ServiceAccount that holds `use` on [`RUNTIME`].
const USER: &str = "system:serviceaccount:serving:lumen-user";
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
            ("t-user", USER),
            ("t-stranger", STRANGER),
            ("t-google", GOOGLE_USER),
        ]);
        let mut cluster = Self {
            tokens,
            grants: HashSet::new(),
            access_reachable: true,
            asked: Mutex::new(Vec::new()),
        };
        cluster.grant(USER, RUNTIMES_RESOURCE, Some(RUNTIME), RUNTIME_VERB);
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

/// One row of the matrix: the endpoint.
struct Row {
    method: &'static str,
    path: &'static str,
    body: Option<Value>,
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
        },
        Row {
            method: "POST",
            path: "/collections/users/index",
            body: Some(index),
        },
        Row {
            method: "POST",
            path: "/collections/users/search",
            body: Some(search),
        },
        Row {
            method: "GET",
            path: "/collections/users/stats",
            body: None,
        },
        Row {
            method: "DELETE",
            path: "/collections/users",
            body: None,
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
            .add_header("authorization", "Bearer t-user")
            .await
            .status_code()
            .as_u16(),
        404,
        "the runtime-granted caller reaches the handler even when the collection is absent"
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
        ("delegated_auth_access_reviews_total", 2),
        ("delegated_auth_allowed_total", 1),
        ("delegated_auth_denied_total", 1),
    ] {
        assert_eq!(
            delegated_metric(&after, name),
            expected,
            "{name} must reflect the routed allowed and denied requests"
        );
    }
}

/// The whole matrix in one pass: for every endpoint, the ungranted
/// ServiceAccount is denied, and the runtime-granted one gets through.
///
/// The denials run before the success so the 403s are answered by a server in
/// the same state the success will see — a 403 that only happened because the
/// collection did not exist yet would prove nothing.
#[tokio::test]
async fn the_runtime_grant_admits_every_row_and_denies_the_stranger() {
    let cluster = Arc::new(Cluster::new());
    let s = delegated_server(cluster.clone());

    for row in rows() {
        assert_eq!(
            status(&s, &row, Some("t-stranger")).await,
            403,
            "{} {} must deny a ServiceAccount with no runtime grant",
            row.method,
            row.path
        );
        let code = status(&s, &row, Some("t-user")).await;
        assert!(
            (200..300).contains(&code),
            "{} {} with the runtime grant returned {code}",
            row.method,
            row.path
        );
    }
}

/// The runtime check covers every protected route, including the diagnostic
/// `/debug/cluster`, while the four probe routes stay open.
#[tokio::test]
async fn the_runtime_check_covers_debug_cluster_and_leaves_the_probe_routes_open() {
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
    let granted = s
        .get("/debug/cluster")
        .add_header("authorization", "Bearer t-user")
        .await
        .status_code()
        .as_u16();
    assert!(
        granted != 401 && granted != 403,
        "/debug/cluster with the runtime grant must pass the check, got {granted}"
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

/// An apiserver that cannot answer is 503. Never 200 — that would be a
/// fail-open — and never 403, which would report a policy decision nobody made.
#[tokio::test]
async fn an_authorization_outage_is_503() {
    let cluster = Arc::new(Cluster::new().unreachable_authorizer());
    let s = delegated_server(cluster);

    for row in rows() {
        assert_eq!(
            status(&s, &row, Some("t-user")).await,
            503,
            "{} {} during an apiserver outage",
            row.method,
            row.path
        );
    }
}
// CODEGEN-END
