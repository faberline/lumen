//! Partition decision for one StatefulSet of Raft members.
//!
//! [`plan_partition`] picks the `rollingUpdate.partition` to render. It reads
//! state only from its facts and performs no I/O.

use std::collections::BTreeMap;

use service_k8s::rollout::{plan_rollout, HoldReason, ObservedRollout, RolloutGate, RolloutStep};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod fault_tests;

/// Observed status of one member pod.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberFact {
    pub ordinal: u32,
    pub revision: String,
    pub ready: bool,
}

/// Observed facts of one StatefulSet at one moment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatefulSetFacts {
    pub replicas: u32,
    pub generation: i64,
    pub observed_generation: i64,
    pub current_revision: String,
    pub update_revision: String,
    pub partition: u32,
    pub members: Vec<MemberFact>,
}

/// The partition to render, and why the rollout holds, if it does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionPlan {
    pub partition: u32,
    pub hold: Option<HoldReason>,
}

/// Partition per StatefulSet name. A name without an entry renders as today.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RolloutPartitions(pub BTreeMap<String, u32>);

/// Decide the partition for one StatefulSet from its facts.
///
/// Steady state (current equals update, every ordinal on update) holds every
/// pod until the driver releases one. Otherwise the shared rollout planner
/// decides; a hold keeps the partition the facts show.
pub fn plan_partition(
    facts: &StatefulSetFacts,
    app_healthy: &BTreeMap<u32, bool>,
    paused: bool,
) -> PartitionPlan {
    let steady = facts.current_revision == facts.update_revision
        && (0..facts.replicas).all(|ordinal| {
            facts
                .members
                .iter()
                .any(|m| m.ordinal == ordinal && m.revision == facts.update_revision)
        });
    if steady {
        return PartitionPlan {
            partition: facts.replicas,
            hold: None,
        };
    }

    let mut observed = ObservedRollout::new(
        facts.replicas,
        facts.generation,
        facts.observed_generation,
        facts.current_revision.clone(),
        facts.update_revision.clone(),
        facts.partition,
    );
    for member in &facts.members {
        observed = observed.with_member(member.ordinal, member.revision.clone(), member.ready);
    }
    let gate = RolloutGate::new(paused, app_healthy.clone());

    match plan_rollout(&observed, &gate) {
        RolloutStep::SetPartition { partition, .. } => PartitionPlan {
            partition,
            hold: None,
        },
        RolloutStep::Hold { reason } => PartitionPlan {
            partition: facts.partition,
            hold: Some(reason),
        },
        RolloutStep::Complete => PartitionPlan {
            partition: facts.partition,
            hold: None,
        },
    }
}
