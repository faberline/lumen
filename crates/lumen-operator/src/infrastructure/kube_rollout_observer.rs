//! [`RolloutObserver`] over the Kubernetes API (#540): one StatefulSet and its
//! member pods, read into the facts that the partition decision takes.

use std::collections::BTreeMap;

use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::Pod;
use kube::api::{Api, ListParams};
use kube::Client;

use crate::application::member_rollout::{MemberFact, StatefulSetFacts};
use crate::application::reconcile::rollout_partitions::{LiveStatefulSet, RolloutObserver};

/// The pod label that names the ControllerRevision a pod runs.
const REVISION_LABEL: &str = "controller-revision-hash";

/// Production [`RolloutObserver`]: real `kube::Client` calls.
pub(crate) struct KubeRolloutObserver {
    pub(crate) client: Client,
}

#[async_trait::async_trait]
impl RolloutObserver for KubeRolloutObserver {
    async fn observe(
        &self,
        namespace: &str,
        name: &str,
    ) -> anyhow::Result<Option<LiveStatefulSet>> {
        let sets: Api<StatefulSet> = Api::namespaced(self.client.clone(), namespace);
        let Some(sts) = sets.get_opt(name).await? else {
            return Ok(None);
        };
        let selector = sts
            .spec
            .as_ref()
            .and_then(|spec| spec.selector.match_labels.as_ref())
            .map(|labels| {
                labels
                    .iter()
                    .map(|(key, value)| format!("{key}={value}"))
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .unwrap_or_default();
        let pods: Api<Pod> = Api::namespaced(self.client.clone(), namespace);
        let list = pods.list(&ListParams::default().labels(&selector)).await?;
        Ok(live_statefulset(&sts, &list.items))
    }
}

/// The live facts of one StatefulSet and its member pods. Pure: the caller
/// reads the objects.
///
/// Members are the pods named `<set>-<digits>`; any other pod is ignored.
pub(crate) fn live_statefulset(sts: &StatefulSet, pods: &[Pod]) -> Option<LiveStatefulSet> {
    let set_name = sts.metadata.name.as_ref()?;
    let spec = sts.spec.as_ref();
    let status = sts.status.as_ref();

    let replicas = spec
        .and_then(|spec| spec.replicas)
        .map(|n| u32::try_from(n).unwrap_or(0))
        .unwrap_or(1);
    let partition = spec
        .and_then(|spec| spec.update_strategy.as_ref())
        .and_then(|strategy| strategy.rolling_update.as_ref())
        .and_then(|rolling| rolling.partition)
        .map(|n| u32::try_from(n).unwrap_or(0))
        .unwrap_or(0);

    let prefix = format!("{set_name}-");
    let mut members: Vec<(u32, MemberFact, bool)> = Vec::new();
    for pod in pods {
        let Some(pod_name) = pod.metadata.name.as_deref() else {
            continue;
        };
        let Some(suffix) = pod_name.strip_prefix(&prefix) else {
            continue;
        };
        if suffix.is_empty() || !suffix.chars().all(|c| c.is_ascii_digit()) {
            continue;
        }
        let Ok(ordinal) = suffix.parse::<u32>() else {
            continue;
        };
        let revision = pod
            .metadata
            .labels
            .as_ref()
            .and_then(|labels| labels.get(REVISION_LABEL))
            .cloned()
            .unwrap_or_default();
        let ready = pod
            .status
            .as_ref()
            .and_then(|status| status.conditions.as_ref())
            .is_some_and(|conditions| {
                conditions
                    .iter()
                    .any(|c| c.type_ == "Ready" && c.status == "True")
            });
        let terminating = pod.metadata.deletion_timestamp.is_some();
        members.push((
            ordinal,
            MemberFact {
                ordinal,
                revision,
                ready,
            },
            ready && !terminating,
        ));
    }
    members.sort_by_key(|(ordinal, _, _)| *ordinal);

    let app_healthy: BTreeMap<u32, bool> = members
        .iter()
        .map(|(ordinal, _, healthy)| (*ordinal, *healthy))
        .collect();

    Some(LiveStatefulSet {
        facts: StatefulSetFacts {
            replicas,
            generation: sts.metadata.generation.unwrap_or(0),
            observed_generation: status.and_then(|s| s.observed_generation).unwrap_or(0),
            current_revision: status
                .and_then(|s| s.current_revision.clone())
                .unwrap_or_default(),
            update_revision: status
                .and_then(|s| s.update_revision.clone())
                .unwrap_or_default(),
            partition,
            members: members.into_iter().map(|(_, fact, _)| fact).collect(),
        },
        app_healthy,
    })
}

#[cfg(test)]
mod tests;
