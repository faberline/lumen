#![cfg(feature = "operator")]

//! #33 child 2: the retained-PVC takeover decision applied inside
//! `reconcile_plan`. The fake cluster answers the PVC list of the `Lumen`'s
//! namespace, records every PVC PATCH, and answers the other calls as
//! `capacity_catalog_client` does.

use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use axum::http::{Request, Response, StatusCode};
use kube::client::Body;
use kube::Client;
use lumen::operator::Lumen;
use serde_json::{json, Value};
use service_k8s::ManagedService;
use tower::service_fn;

/// The runtime-uid label of `lumen-operator` (`render::RUNTIME_UID_LABEL`).
const UID_LABEL: &str = "lumen.dev/runtime-uid";
/// The authority label of `lumen-operator` (`render::AUTHORITY_LABEL`).
const AUTHORITY_LABEL: &str = "lumen.dev/authority";
/// The adopt annotation (`ADOPT_FROM_UID_ANNOTATION`).
const ADOPT_ANNOTATION: &str = "lumen.faberline/adopt-from-uid";
const NAMESPACE: &str = "acme";
const NEW_UID: &str = "uid-1234";

/// `(method, path, body)` of every request; the body is `Null` except on PATCH.
type Recorded = Arc<Mutex<Vec<(String, String, Value)>>>;

fn pvc(name: &str, uid: Option<&str>, adopt_from: Option<&str>) -> Value {
    let mut labels = json!({
        "app.kubernetes.io/instance": "search",
        AUTHORITY_LABEL: "lumen-operator",
    });
    if let Some(uid) = uid {
        labels[UID_LABEL] = json!(uid);
    }
    let mut annotations = json!({});
    if let Some(from) = adopt_from {
        annotations[ADOPT_ANNOTATION] = json!(from);
    }
    json!({
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {
            "name": name,
            "namespace": NAMESPACE,
            "labels": labels,
            "annotations": annotations,
        },
    })
}

fn cluster_client(pvcs: Vec<Value>) -> (Client, Recorded) {
    let recorded: Recorded = Arc::new(Mutex::new(Vec::new()));
    let seen = recorded.clone();
    let service = service_fn(move |req: Request<Body>| {
        let seen = seen.clone();
        let pvcs = pvcs.clone();
        async move {
            let method = req.method().to_string();
            let path = req.uri().path().to_string();
            let request_body = if method == "PATCH" {
                let bytes =
                    axum::body::to_bytes(axum::body::Body::new(req.into_body()), usize::MAX)
                        .await
                        .unwrap_or_default();
                serde_json::from_slice(&bytes).unwrap_or(Value::Null)
            } else {
                Value::Null
            };
            seen.lock()
                .unwrap()
                .push((method.clone(), path.clone(), request_body));

            let (status, body) = if method == "GET" && path.ends_with("/persistentvolumeclaims") {
                (
                    StatusCode::OK,
                    json!({
                        "apiVersion": "v1",
                        "kind": "PersistentVolumeClaimList",
                        "metadata": {},
                        "items": pvcs,
                    }),
                )
            } else if method == "PATCH" && path.contains("/persistentvolumeclaims/") {
                // The apiserver answers the patched claim.
                let name = path.rsplit('/').next().unwrap_or_default().to_string();
                let patched = pvcs
                    .iter()
                    .find(|item| item["metadata"]["name"] == name)
                    .cloned()
                    .unwrap_or_else(|| pvc(&name, None, None));
                (StatusCode::OK, patched)
            } else if method == "PATCH" {
                (
                    StatusCode::OK,
                    json!({
                        "apiVersion": "rbac.authorization.k8s.io/v1",
                        "kind": "ClusterRoleBinding",
                        "metadata": {"name": "auth-delegation"}
                    }),
                )
            } else {
                // No capacity catalog ConfigMap: native placement never reads it.
                (
                    StatusCode::NOT_FOUND,
                    json!({
                        "apiVersion": "v1",
                        "kind": "Status",
                        "status": "Failure",
                        "reason": "NotFound",
                        "code": 404
                    }),
                )
            };
            let response = Response::builder()
                .status(status)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap();
            Ok::<_, Infallible>(response)
        }
    });
    (Client::new(service, "default"), recorded)
}

/// A `Lumen` with a uid and a native placement, so the plan renders its
/// StatefulSet without the capacity catalog.
fn native_lumen() -> Lumen {
    serde_json::from_value(json!({
        "apiVersion": "lumen.dev/v1alpha1",
        "kind": "Lumen",
        "metadata": {"name": "search", "namespace": NAMESPACE, "uid": NEW_UID},
        "spec": {
            "image": "lumen:test",
            "placement": {
                "nodeSelector": {"cloud.google.com/gke-nodepool": "lumen-ssd"}
            }
        }
    }))
    .expect("valid test Lumen")
}

fn statefulset_applied(children: &[Value]) -> bool {
    children.iter().any(|child| child["kind"] == "StatefulSet")
}

fn pvc_patches(recorded: &[(String, String, Value)]) -> Vec<(String, Value)> {
    recorded
        .iter()
        .filter(|(method, path, _)| method == "PATCH" && path.contains("/persistentvolumeclaims/"))
        .map(|(_, path, body)| (path.clone(), body.clone()))
        .collect()
}

#[tokio::test]
async fn old_uid_without_annotation_applies_no_statefulset() {
    let (client, recorded) = cluster_client(vec![pvc("search-data-0", Some("uid-old"), None)]);
    let plan = native_lumen()
        .reconcile_plan(client)
        .await
        .expect("a refusal is a plan, not an error");

    assert!(
        !statefulset_applied(plan.children()),
        "a refused takeover must apply no StatefulSet: {:?}",
        plan.children()
    );
    let seen = recorded.lock().unwrap().clone();
    assert!(
        pvc_patches(&seen).is_empty(),
        "a refusal must patch no PVC: {seen:?}"
    );
}

#[tokio::test]
async fn matching_annotation_restamps_and_applies_the_statefulset() {
    let (client, recorded) =
        cluster_client(vec![pvc("search-data-0", Some("uid-old"), Some("uid-old"))]);
    let plan = native_lumen()
        .reconcile_plan(client)
        .await
        .expect("adopt plan");

    assert!(
        statefulset_applied(plan.children()),
        "an adopted takeover applies the StatefulSet: {:?}",
        plan.children()
    );
    let seen = recorded.lock().unwrap().clone();
    let patches = pvc_patches(&seen);
    assert_eq!(patches.len(), 1, "exactly one PVC PATCH: {seen:?}");
    let (path, body) = &patches[0];
    assert_eq!(
        path,
        "/api/v1/namespaces/acme/persistentvolumeclaims/search-data-0"
    );
    assert_eq!(body["metadata"]["labels"][UID_LABEL], json!(NEW_UID));
    assert_eq!(
        body["metadata"]["annotations"][ADOPT_ANNOTATION],
        Value::Null
    );
}

#[tokio::test]
async fn fresh_namespace_applies_the_statefulset_as_today() {
    let (client, recorded) = cluster_client(Vec::new());
    let plan = native_lumen()
        .reconcile_plan(client)
        .await
        .expect("fresh plan");

    assert!(
        statefulset_applied(plan.children()),
        "a fresh namespace applies the StatefulSet: {:?}",
        plan.children()
    );
    let seen = recorded.lock().unwrap().clone();
    assert!(pvc_patches(&seen).is_empty(), "no PVC to patch: {seen:?}");
}
