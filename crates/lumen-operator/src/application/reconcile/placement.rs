//! Placement of the child objects of a `Lumen`: the native Kubernetes path or
//! the capacity-catalog path. A catalog refusal is a verdict in the plan
//! context (`capacityError`), not an error of the reconcile.

use serde_json::{Map, Value};

use crate::application::member_rollout::RolloutPartitions;
use crate::application::reconcile::plan_verdicts::CAPACITY_CONTEXT_KEY;
use crate::application::render;
use crate::domain::capacity::{preflight, CapacityCatalog, Rejection};
use crate::domain::lumen_spec::{Lumen, PlacementProvider};

/// Whether the reconcile must read the capacity catalog for `lumen`.
///
/// `provider: Kubernetes` never reads it. So does the old implicit native
/// path (a non-empty `nodeSelector` with the default machine type, kept for
/// existing manifests; STATUS.md row `kubernetes-native-placement`).
pub fn uses_catalog(lumen: &Lumen) -> bool {
    let placement = &lumen.spec.placement;
    if placement.provider == PlacementProvider::Kubernetes {
        return false;
    }
    let legacy_native = !placement.node_selector.is_empty()
        && placement.initial_machine_type == crate::domain::capacity::DEFAULT_INITIAL_MACHINE_TYPE;
    !legacy_native
}

/// The child objects of `lumen`. `catalog` is `None` on the native path;
/// on the catalog path it is the result of the catalog read.
///
/// A refusal of the catalog is carried in `context` under
/// [`CAPACITY_CONTEXT_KEY`] and the plan has no children. The refusal never
/// fails the reconcile.
pub fn placement_children(
    lumen: &Lumen,
    catalog: Option<Result<CapacityCatalog, Rejection>>,
    partitions: &RolloutPartitions,
    context: &mut Map<String, Value>,
) -> anyhow::Result<Vec<Value>> {
    let profile = match catalog {
        None => None,
        Some(Err(rejection)) => return Ok(refuse(rejection, context)),
        Some(Ok(catalog)) => {
            match preflight::resolve_machine_type(
                &lumen.spec.placement.initial_machine_type,
                &catalog,
            ) {
                Ok(profile) => Some(profile),
                Err(rejection) => return Ok(refuse(rejection, context)),
            }
        }
    };
    render::render_with_partitions(lumen, profile.as_ref(), partitions)
        .map_err(|error| anyhow::anyhow!(error))
}

fn refuse(rejection: Rejection, context: &mut Map<String, Value>) -> Vec<Value> {
    context.insert(
        CAPACITY_CONTEXT_KEY.to_string(),
        Value::String(rejection.message),
    );
    Vec::new()
}
