//! #672 (2/3 of #60): the placement provider picks the catalog path, and a
//! refused catalog is carried in the plan's context as a verdict.

use std::collections::BTreeMap;

use serde_json::json;
use service_k8s::{ConditionStatus, ManagedService};

use crate::application::member_rollout::RolloutPartitions;
use crate::application::reconcile::placement::{placement_children, uses_catalog};
use crate::application::reconcile::plan_verdicts::CAPACITY_CONTEXT_KEY;
use crate::application::reconcile::tests::condition;
use crate::application::reconcile::tests::hpa::hpa_test_lumen;
use crate::application::reconcile::tests::ready_facts;
use crate::domain::capacity::{
    CapacityCatalog, CatalogEntry, Rejection, RejectionReason, DEFAULT_INITIAL_MACHINE_TYPE,
};
use crate::domain::lumen_spec::{Lumen, PlacementProvider};

/// A catalog that resolves the default machine type and nothing else.
fn catalog_with_default_machine_type() -> CapacityCatalog {
    CapacityCatalog::new(vec![CatalogEntry::new(
        DEFAULT_INITIAL_MACHINE_TYPE,
        "lumen.axiom.dev/capacity-profile",
        "ready",
        42,
    )])
}

/// A `Lumen` with one serving shard and one replica, placement left to the test.
fn placement_lumen() -> Lumen {
    hpa_test_lumen("search", "acme-placement", 1, 1)
}

fn one_selector() -> BTreeMap<String, String> {
    BTreeMap::from([(
        "cloud.google.com/gke-nodepool".to_string(),
        "lumen-ssd".to_string(),
    )])
}

fn missing_catalog() -> Rejection {
    Rejection {
        reason: RejectionReason::CatalogMissing,
        field_path: "catalog".to_string(),
        message: "catalog ConfigMap missing".to_string(),
    }
}

#[test]
fn kubernetes_provider_never_reads_the_catalog() {
    let mut lumen = placement_lumen();
    lumen.spec.placement.provider = PlacementProvider::Kubernetes;
    lumen.spec.placement.node_selector = one_selector();

    assert!(!uses_catalog(&lumen));
    let mut context = serde_json::Map::new();
    let children = placement_children(&lumen, None, &RolloutPartitions::default(), &mut context)
        .expect("native placement renders");
    assert!(!children.is_empty(), "native placement renders children");
    assert!(
        !context.contains_key(CAPACITY_CONTEXT_KEY),
        "native placement has no capacity verdict: {context:?}"
    );
}

#[test]
fn kubernetes_provider_ignores_a_refused_catalog_it_was_never_given() {
    // Without a selector the Catalog path would be taken; `provider` says no.
    let mut lumen = placement_lumen();
    lumen.spec.placement.provider = PlacementProvider::Kubernetes;

    assert!(!uses_catalog(&lumen));
}

#[test]
fn catalog_provider_missing_catalog_is_capacity_refused() {
    let lumen = placement_lumen();
    assert!(uses_catalog(&lumen));

    let mut context = serde_json::Map::new();
    let children = placement_children(
        &lumen,
        Some(Err(missing_catalog())),
        &RolloutPartitions::default(),
        &mut context,
    )
    .expect("a missing catalog is a verdict, not an error");

    assert!(
        children.is_empty(),
        "a refused capacity renders no children"
    );
    assert_eq!(
        context.get(CAPACITY_CONTEXT_KEY),
        Some(&json!("catalog ConfigMap missing")),
        "got: {context:?}"
    );

    let facts = lumen.conditions(
        &ready_facts("search", 1),
        &serde_json::Value::Object(context),
    );
    let capacity = condition(&facts, "CapacityReady");
    assert_eq!(capacity.status, ConditionStatus::False, "got: {facts:?}");
    assert_eq!(capacity.reason, "CapacityRefused");
}

#[test]
fn catalog_provider_incompatible_catalog_is_capacity_refused() {
    // The catalog is readable but has no entry for the requested machine type.
    let mut lumen = placement_lumen();
    lumen.spec.placement.initial_machine_type = "n2-standard-64".to_string();

    let mut context = serde_json::Map::new();
    let children = placement_children(
        &lumen,
        Some(Ok(catalog_with_default_machine_type())),
        &RolloutPartitions::default(),
        &mut context,
    )
    .expect("an incompatible catalog is a verdict, not an error");

    assert!(
        children.is_empty(),
        "a refused capacity renders no children"
    );
    let verdict = context
        .get(CAPACITY_CONTEXT_KEY)
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    assert!(!verdict.is_empty(), "got: {context:?}");

    let facts = lumen.conditions(
        &ready_facts("search", 1),
        &serde_json::Value::Object(context),
    );
    let capacity = condition(&facts, "CapacityReady");
    assert_eq!(capacity.status, ConditionStatus::False, "got: {facts:?}");
    assert_eq!(capacity.reason, "CapacityRefused");
}

#[test]
fn catalog_provider_resolvable_catalog_stays_ready() {
    // Negative control: a catalog that resolves must not leave a verdict behind.
    let lumen = placement_lumen();

    let mut context = serde_json::Map::new();
    let children = placement_children(
        &lumen,
        Some(Ok(catalog_with_default_machine_type())),
        &RolloutPartitions::default(),
        &mut context,
    )
    .expect("a resolvable catalog renders");

    assert!(!children.is_empty(), "a resolved profile renders children");
    assert!(
        !context.contains_key(CAPACITY_CONTEXT_KEY),
        "got: {context:?}"
    );
}

#[test]
fn old_manifest_with_node_selector_keeps_native_path() {
    // No `provider` field: the default is Catalog, but the old selector rule
    // keeps the native path, so no catalog read happens.
    let mut lumen = placement_lumen();
    lumen.spec.placement.node_selector = one_selector();
    assert_eq!(lumen.spec.placement.provider, PlacementProvider::Catalog);

    assert!(!uses_catalog(&lumen));
    let mut context = serde_json::Map::new();
    let children = placement_children(&lumen, None, &RolloutPartitions::default(), &mut context)
        .expect("old selector manifest renders natively");
    assert!(!children.is_empty());
    assert!(
        !context.contains_key(CAPACITY_CONTEXT_KEY),
        "got: {context:?}"
    );
}

#[test]
fn non_default_machine_type_with_selector_still_uses_the_catalog() {
    let mut lumen = placement_lumen();
    lumen.spec.placement.node_selector = one_selector();
    lumen.spec.placement.initial_machine_type = "n2-standard-64".to_string();

    assert!(uses_catalog(&lumen));
}
