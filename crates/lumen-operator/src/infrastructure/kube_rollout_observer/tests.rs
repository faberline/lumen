use std::collections::BTreeMap;

use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::Pod;
use serde_json::json;

use crate::application::member_rollout::{MemberFact, StatefulSetFacts};
use crate::infrastructure::kube_rollout_observer::live_statefulset;

fn statefulset(value: serde_json::Value) -> StatefulSet {
    serde_json::from_value(value).expect("StatefulSet")
}

fn pod(value: serde_json::Value) -> Pod {
    serde_json::from_value(value).expect("Pod")
}

/// A member pod named `<set>-<ordinal>` on `revision`, Ready or not.
fn member(set: &str, ordinal: u32, revision: &str, ready: &str) -> Pod {
    pod(json!({
        "metadata": {
            "name": format!("{set}-{ordinal}"),
            "labels": { "controller-revision-hash": revision }
        },
        "status": { "conditions": [{ "type": "Ready", "status": ready }] }
    }))
}

#[test]
fn live_statefulset_reads_status_strategy_and_pods() {
    let sts = statefulset(json!({
        "metadata": { "name": "search", "generation": 4 },
        "spec": {
            "replicas": 3,
            "selector": { "matchLabels": { "app": "search" } },
            "updateStrategy": { "rollingUpdate": { "partition": 2 } }
        },
        "status": {
            "observedGeneration": 4,
            "currentRevision": "rev-a",
            "updateRevision": "rev-b"
        }
    }));
    let pods = [
        member("search", 0, "rev-a", "True"),
        member("search", 1, "rev-a", "True"),
        member("search", 2, "rev-b", "False"),
    ];

    let live = live_statefulset(&sts, &pods).expect("live");

    assert_eq!(
        live.facts,
        StatefulSetFacts {
            replicas: 3,
            generation: 4,
            observed_generation: 4,
            current_revision: "rev-a".into(),
            update_revision: "rev-b".into(),
            partition: 2,
            members: vec![
                MemberFact {
                    ordinal: 0,
                    revision: "rev-a".into(),
                    ready: true,
                },
                MemberFact {
                    ordinal: 1,
                    revision: "rev-a".into(),
                    ready: true,
                },
                MemberFact {
                    ordinal: 2,
                    revision: "rev-b".into(),
                    ready: false,
                },
            ],
        }
    );
    assert_eq!(
        live.app_healthy,
        BTreeMap::from([(0, true), (1, true), (2, false)])
    );
}

#[test]
fn missing_rolling_update_partition_defaults_to_zero() {
    let sts = statefulset(json!({
        "metadata": { "name": "search", "generation": 1 },
        "spec": { "replicas": 3, "selector": { "matchLabels": { "app": "search" } } },
        "status": { "observedGeneration": 1, "currentRevision": "rev-a", "updateRevision": "rev-a" }
    }));

    let live = live_statefulset(&sts, &[]).expect("live");

    assert_eq!(live.facts.partition, 0);
}

#[test]
fn terminating_pod_is_not_healthy() {
    let sts = statefulset(json!({
        "metadata": { "name": "search", "generation": 1 },
        "spec": { "replicas": 1, "selector": { "matchLabels": { "app": "search" } } },
        "status": { "observedGeneration": 1, "currentRevision": "rev-a", "updateRevision": "rev-a" }
    }));
    let terminating = pod(json!({
        "metadata": {
            "name": "search-0",
            "labels": { "controller-revision-hash": "rev-a" },
            "deletionTimestamp": "2026-12-01T10:00:00Z"
        },
        "status": { "conditions": [{ "type": "Ready", "status": "True" }] }
    }));

    let live = live_statefulset(&sts, &[terminating]).expect("live");

    assert!(live.facts.members[0].ready);
    assert_eq!(live.app_healthy, BTreeMap::from([(0, false)]));
}

#[test]
fn pod_with_a_foreign_name_is_ignored() {
    let sts = statefulset(json!({
        "metadata": { "name": "search", "generation": 1 },
        "spec": { "replicas": 1, "selector": { "matchLabels": { "app": "search" } } },
        "status": { "observedGeneration": 1, "currentRevision": "rev-a", "updateRevision": "rev-a" }
    }));
    let foreign = member("search-extra", 0, "rev-a", "True");
    let stray = pod(json!({
        "metadata": { "name": "search-extra", "labels": { "controller-revision-hash": "rev-a" } },
        "status": { "conditions": [{ "type": "Ready", "status": "True" }] }
    }));

    let live = live_statefulset(&sts, &[stray, foreign]).expect("live");

    assert!(live.facts.members.is_empty());
    assert!(live.app_healthy.is_empty());
}
