use std::collections::BTreeMap;

use serde_json::{Map, Value};
use service_k8s::{ConditionStatus, ManagedService};

use crate::application::member_rollout::RolloutPartitions;
use crate::application::reconcile::placement::{placement_children, uses_catalog};
use crate::application::reconcile::plan_verdicts::CAPACITY_CONTEXT_KEY;
use crate::application::reconcile::tests::condition;
use crate::application::reconcile::tests::hpa::hpa_test_lumen;
use crate::application::reconcile::tests::ready_facts;
use crate::domain::capacity::{
    CapacityCatalog, Rejection, RejectionReason, DEFAULT_INITIAL_MACHINE_TYPE,
};
use crate::domain::lumen_spec::{Lumen, PlacementProvider};

/// A catalog that resolves the default machine type.
fn default_catalog() -> CapacityCatalog {
    let json = format!(
        r#"{{"version":"1.0.0","entries":[{{"machine_type":"{d}","selector":"lumen.axiom.dev/capacity-profile={d}","stable_selector":{{"key":"lumen.axiom.dev/capacity-profile","value":"{d}"}},"max_nodes":42,"min_nodes":0,"lifecycle_state":"ready","pool_group":"lumen-data"}}]}}"#,
        d = DEFAULT_INITIAL_MACHINE_TYPE
    );
    CapacityCatalog::from_json(&json).expect("catalog fixture parses")
}

fn lumen_with(provider: PlacementProvider, selector: bool, machine_type: &str) -> Lumen {
    let mut lumen = hpa_test_lumen("search", "acme", 1, 1);
    lumen.spec.placement.provider = provider;
    if selector {
        lumen.spec.placement.node_selector =
            BTreeMap::from([("cloud.google.com/gke-nodepool".into(), "lumen-ssd".into())]);
    }
    lumen.spec.placement.initial_machine_type = machine_type.to_string();
    lumen
}

fn missing_catalog() -> Rejection {
    Rejection {
        reason: RejectionReason::CatalogMissing,
        field_path: "catalog".into(),
        message: "catalog ConfigMap missing".into(),
    }
}

/// The `CapacityReady` condition of `lumen` for a plan context.
fn capacity_ready_of(lumen: &Lumen, context: &Map<String, Value>) -> (ConditionStatus, String) {
    let facts = lumen.conditions(&ready_facts("search", 1), &Value::Object(context.clone()));
    let capacity = condition(&facts, "CapacityReady");
    (capacity.status, capacity.reason.clone())
}

#[test]
fn kubernetes_provider_never_reads_the_catalog() {
    let lumen = lumen_with(
        PlacementProvider::Kubernetes,
        true,
        DEFAULT_INITIAL_MACHINE_TYPE,
    );
    assert!(!uses_catalog(&lumen));
    let mut context = Map::new();
    let children = placement_children(&lumen, None, &RolloutPartitions::default(), &mut context)
        .expect("native placement renders");
    assert!(!children.is_empty());
    assert!(!context.contains_key(CAPACITY_CONTEXT_KEY));
}

#[test]
fn kubernetes_provider_ignores_a_refused_catalog_it_was_never_given() {
    let lumen = lumen_with(
        PlacementProvider::Kubernetes,
        false,
        DEFAULT_INITIAL_MACHINE_TYPE,
    );
    assert!(!uses_catalog(&lumen));
}

#[test]
fn catalog_provider_missing_catalog_is_capacity_refused() {
    let lumen = lumen_with(
        PlacementProvider::Catalog,
        false,
        DEFAULT_INITIAL_MACHINE_TYPE,
    );
    assert!(uses_catalog(&lumen));
    let mut context = Map::new();
    let children = placement_children(
        &lumen,
        Some(Err(missing_catalog())),
        &RolloutPartitions::default(),
        &mut context,
    )
    .expect("a missing catalog is a verdict, not an error");
    assert!(children.is_empty());
    assert_eq!(
        context[CAPACITY_CONTEXT_KEY],
        Value::String("catalog ConfigMap missing".into())
    );
    let (status, reason) = capacity_ready_of(&lumen, &context);
    assert_eq!(status, ConditionStatus::False);
    assert_eq!(reason, "CapacityRefused");
}

#[test]
fn catalog_provider_incompatible_catalog_is_capacity_refused() {
    let lumen = lumen_with(PlacementProvider::Catalog, false, "n2-standard-64");
    let mut context = Map::new();
    let children = placement_children(
        &lumen,
        Some(Ok(default_catalog())),
        &RolloutPartitions::default(),
        &mut context,
    )
    .expect("an incompatible catalog is a verdict, not an error");
    assert!(children.is_empty());
    let message = context
        .get(CAPACITY_CONTEXT_KEY)
        .and_then(Value::as_str)
        .unwrap_or_default();
    assert!(
        !message.is_empty(),
        "capacityError must be a non-empty string"
    );
    let (status, reason) = capacity_ready_of(&lumen, &context);
    assert_eq!(status, ConditionStatus::False);
    assert_eq!(reason, "CapacityRefused");
}

#[test]
fn catalog_provider_resolvable_catalog_stays_ready() {
    // Negative control: this fails if the refusal is always inserted or the
    // children are always empty.
    let lumen = lumen_with(
        PlacementProvider::Catalog,
        false,
        DEFAULT_INITIAL_MACHINE_TYPE,
    );
    let mut context = Map::new();
    let children = placement_children(
        &lumen,
        Some(Ok(default_catalog())),
        &RolloutPartitions::default(),
        &mut context,
    )
    .expect("a resolvable catalog renders");
    assert!(!children.is_empty());
    assert!(!context.contains_key(CAPACITY_CONTEXT_KEY));
}

#[test]
fn old_manifest_with_node_selector_keeps_native_path() {
    let lumen = lumen_with(
        PlacementProvider::Catalog,
        true,
        DEFAULT_INITIAL_MACHINE_TYPE,
    );
    assert!(!uses_catalog(&lumen));
    let mut context = Map::new();
    let children = placement_children(&lumen, None, &RolloutPartitions::default(), &mut context)
        .expect("the legacy selector path renders");
    assert!(!children.is_empty());
    assert!(!context.contains_key(CAPACITY_CONTEXT_KEY));
}

#[test]
fn non_default_machine_type_with_selector_still_uses_the_catalog() {
    let lumen = lumen_with(PlacementProvider::Catalog, true, "n2-standard-64");
    assert!(uses_catalog(&lumen));
}
