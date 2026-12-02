//! The live rollout read of the serving StatefulSets (#540, child B of #15).
//!
//! [`plan_rollout_partitions`] reads each serving StatefulSet through a
//! [`RolloutObserver`], decides its `rollingUpdate.partition` with
//! [`plan_partition`], and returns the partitions for the render. A failed
//! read fails the reconcile: it never renders partition 0 or the replica count.

use std::collections::BTreeMap;

use crate::application::member_rollout::{plan_partition, RolloutPartitions, StatefulSetFacts};
use crate::application::render;
use crate::domain::lumen_spec::Lumen;

/// What one live StatefulSet shows, read once per reconcile.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LiveStatefulSet {
    pub(crate) facts: StatefulSetFacts,
    /// Per ordinal: the pod is Ready and not terminating.
    pub(crate) app_healthy: BTreeMap<u32, bool>,
}

/// Reads one serving StatefulSet and its pods from the cluster.
#[async_trait::async_trait]
pub(crate) trait RolloutObserver: Send + Sync {
    /// `Ok(None)`: the StatefulSet does not exist (404). `Err`: any other failure.
    async fn observe(&self, namespace: &str, name: &str)
        -> anyhow::Result<Option<LiveStatefulSet>>;
}

/// The partitions to render, and the first hold reason, if a set holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RolloutPlan {
    pub(crate) partitions: RolloutPartitions,
    /// `"<set name>: <hold reason>"` for the first held set in name order.
    pub(crate) hold: Option<String>,
}

/// Decide the partition of every serving StatefulSet from its live state.
///
/// A single-member runtime is never observed: its plan is the default (no
/// partitions), so no kube call happens.
pub(crate) async fn plan_rollout_partitions(
    observer: &dyn RolloutObserver,
    lumen: &Lumen,
) -> anyhow::Result<RolloutPlan> {
    if lumen.spec.replicas_per_shard <= 1 {
        return Ok(RolloutPlan::default());
    }
    let namespace = lumen
        .metadata
        .namespace
        .clone()
        .unwrap_or_else(|| "default".to_string());
    let mut plan = RolloutPlan::default();
    for name in render::serving_set_names(lumen) {
        // The `?` is the fail-the-reconcile rule: no partition is rendered
        // for a set that could not be read.
        let Some(live) = observer.observe(&namespace, &name).await? else {
            continue;
        };
        let decision = plan_partition(&live.facts, &live.app_healthy, false);
        plan.partitions.0.insert(name.clone(), decision.partition);
        if let Some(reason) = decision.hold {
            tracing::info!(set = %name, reason = ?reason, "rollout held");
            if plan.hold.is_none() {
                plan.hold = Some(format!("{name}: {reason:?}"));
            }
        }
    }
    Ok(plan)
}
