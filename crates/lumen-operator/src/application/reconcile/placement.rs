//! Who picks the node placement of the serving pods, and what a refused
//! capacity catalog does to the plan (#672).

use crate::application::member_rollout::RolloutPartitions;
use crate::application::reconcile::plan_verdicts::CAPACITY_CONTEXT_KEY;
use crate::application::render;
use crate::domain::capacity::preflight::resolve_machine_type;
use crate::domain::capacity::{CapacityCatalog, Rejection, DEFAULT_INITIAL_MACHINE_TYPE};
use crate::domain::lumen_spec::{Lumen, PlacementProvider};

/// Whether this reconcile reads the capacity catalog.
///
/// `provider: Kubernetes` never does. So does the old implicit native path: a
/// non-empty selector with the default machine type (STATUS.md row
/// `kubernetes-native-placement`).
pub fn uses_catalog(lumen: &Lumen) -> bool {
    if lumen.spec.placement.provider == PlacementProvider::Kubernetes {
        return false;
    }
    let legacy_native = !lumen.spec.placement.node_selector.is_empty()
        && lumen.spec.placement.initial_machine_type == DEFAULT_INITIAL_MACHINE_TYPE;
    !legacy_native
}

/// The children of the plan for the placement of `lumen`.
///
/// `catalog` is `None` on the native path. On the catalog path a refusal (a
/// missing catalog, or no entry for the machine type) is not an error: it goes
/// into `context` under [`CAPACITY_CONTEXT_KEY`], and the plan has no children.
pub fn placement_children(
    lumen: &Lumen,
    catalog: Option<Result<CapacityCatalog, Rejection>>,
    partitions: &RolloutPartitions,
    context: &mut serde_json::Map<String, serde_json::Value>,
) -> anyhow::Result<Vec<serde_json::Value>> {
    let Some(catalog) = catalog else {
        return render::render_with_partitions(lumen, None, partitions)
            .map_err(|error| anyhow::anyhow!(error));
    };
    let resolved = catalog.and_then(|catalog| {
        resolve_machine_type(&lumen.spec.placement.initial_machine_type, &catalog)
    });
    match resolved {
        Ok(profile) => render::render_with_partitions(lumen, Some(&profile), partitions)
            .map_err(|error| anyhow::anyhow!(error)),
        Err(rejection) => {
            context.insert(
                CAPACITY_CONTEXT_KEY.to_string(),
                serde_json::Value::String(rejection.message),
            );
            Ok(Vec::new())
        }
    }
}
