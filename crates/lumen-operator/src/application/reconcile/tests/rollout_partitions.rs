use std::collections::BTreeMap;
use std::sync::Mutex;

use serde_json::json;
use service_k8s::{ConditionStatus, ManagedService};

use crate::application::member_rollout::{MemberFact, RolloutPartitions, StatefulSetFacts};
use crate::application::reconcile::plan_verdicts::ROLLOUT_HOLD_CONTEXT_KEY;
use crate::application::reconcile::rollout_partitions::{
    plan_rollout_partitions, LiveStatefulSet, RolloutObserver, RolloutPlan,
};
use crate::application::reconcile::tests::condition;
use crate::application::reconcile::tests::hpa::hpa_test_lumen;
use crate::application::reconcile::tests::ready_facts;
use crate::application::render;

const REV_A: &str = "rev-a";
const REV_B: &str = "rev-b";

/// One member as the fakes read it: `(ordinal, revision, ready)`.
type Member = (u32, &'static str, bool);

/// Fake of the cluster read: the StatefulSets by name, a failure switch, and a call count.
#[derive(Default)]
struct FakeRolloutObserver {
    sets: Mutex<BTreeMap<String, LiveStatefulSet>>,
    fails: bool,
    calls: Mutex<u32>,
}

impl FakeRolloutObserver {
    fn with(sets: Vec<(&str, LiveStatefulSet)>) -> Self {
        Self {
            sets: Mutex::new(
                sets.into_iter()
                    .map(|(name, set)| (name.to_string(), set))
                    .collect(),
            ),
            ..Self::default()
        }
    }

    fn failing() -> Self {
        Self {
            fails: true,
            ..Self::default()
        }
    }
}

#[async_trait::async_trait]
impl RolloutObserver for FakeRolloutObserver {
    async fn observe(
        &self,
        _namespace: &str,
        name: &str,
    ) -> anyhow::Result<Option<LiveStatefulSet>> {
        *self.calls.lock().unwrap() += 1;
        if self.fails {
            anyhow::bail!("apiserver unavailable");
        }
        Ok(self.sets.lock().unwrap().get(name).cloned())
    }
}

/// A 3-replica StatefulSet at generation 2, observed at generation 2.
/// `members` is `(ordinal, revision, ready)`; `app_healthy` follows `ready`.
fn live(
    partition: u32,
    current: &str,
    update: &str,
    members: &[(u32, &str, bool)],
) -> LiveStatefulSet {
    LiveStatefulSet {
        facts: StatefulSetFacts {
            replicas: 3,
            generation: 2,
            observed_generation: 2,
            current_revision: current.to_string(),
            update_revision: update.to_string(),
            partition,
            members: members
                .iter()
                .map(|(ordinal, revision, ready)| MemberFact {
                    ordinal: *ordinal,
                    revision: revision.to_string(),
                    ready: *ready,
                })
                .collect(),
        },
        app_healthy: members
            .iter()
            .map(|(ordinal, _, ready)| (*ordinal, *ready))
            .collect(),
    }
}

fn search_lumen() -> crate::domain::lumen_spec::Lumen {
    hpa_test_lumen("search", "acme", 1, 3)
}

async fn plan_for(observer: &FakeRolloutObserver, shards: u32) -> RolloutPlan {
    let lumen = hpa_test_lumen("search", "acme", shards, 3);
    plan_rollout_partitions(observer, &lumen)
        .await
        .expect("plan")
}

#[tokio::test]
async fn new_template_revision_renders_partition_equal_to_replicas() {
    let observer = FakeRolloutObserver::with(vec![(
        "search",
        live(
            0,
            REV_A,
            REV_A,
            &[(0, REV_A, true), (1, REV_A, true), (2, REV_A, true)],
        ),
    )]);
    let lumen = search_lumen();

    let plan = plan_rollout_partitions(&observer, &lumen)
        .await
        .expect("plan");

    assert_eq!(plan.partitions.0.get("search"), Some(&3));
    assert_eq!(plan.hold, None);

    let objects = render::render_with_partitions(&lumen, None, &plan.partitions).expect("render");
    let set = objects
        .iter()
        .find(|o| o["kind"] == "StatefulSet" && o["metadata"]["name"] == "search")
        .expect("search StatefulSet");
    assert_eq!(
        set["spec"]["updateStrategy"]["rollingUpdate"]["partition"],
        json!(3)
    );
}

#[tokio::test]
async fn interrupted_phases_keep_quorum_and_release_one_member() {
    // (live partition, members, expected entry, expected hold)
    let rows: Vec<(u32, Vec<Member>, u32, bool)> = vec![
        // Partition at replicas: nothing released yet.
        (
            3,
            vec![(0, REV_A, true), (1, REV_A, true), (2, REV_A, true)],
            2,
            false,
        ),
        // Partition at 2: ordinal 2 is on the new revision and ready.
        (
            2,
            vec![(0, REV_A, true), (1, REV_A, true), (2, REV_B, true)],
            1,
            false,
        ),
        // Partition at 1: ordinals 1 and 2 are on the new revision.
        (
            1,
            vec![(0, REV_A, true), (1, REV_B, true), (2, REV_B, true)],
            0,
            false,
        ),
        // Partition at 0: every ordinal is on the new revision.
        (
            0,
            vec![(0, REV_B, true), (1, REV_B, true), (2, REV_B, true)],
            0,
            false,
        ),
        // Partition at 2, ordinal 2 released but not Ready: in flight, hold.
        (
            2,
            vec![(0, REV_A, true), (1, REV_A, true), (2, REV_B, false)],
            2,
            true,
        ),
        // Partition at 1, ordinal 1 released but not Ready: in flight, hold.
        (
            1,
            vec![(0, REV_A, true), (1, REV_B, false), (2, REV_B, true)],
            1,
            true,
        ),
        // Partition at 0, ordinal 0 released but not Ready: in flight, hold.
        (
            0,
            vec![(0, REV_B, false), (1, REV_B, true), (2, REV_B, true)],
            0,
            true,
        ),
    ];
    for (partition, members, expected, expected_hold) in rows {
        let observer =
            FakeRolloutObserver::with(vec![("search", live(partition, REV_A, REV_B, &members))]);
        let plan = plan_for(&observer, 1).await;
        let entry = *plan.partitions.0.get("search").expect("entry");

        assert_eq!(entry, expected, "partition {partition}");
        assert_eq!(plan.hold.is_some(), expected_hold, "partition {partition}");
        // At most one step down per reconcile: never two members released.
        assert!(
            entry + 1 >= partition,
            "partition {partition} released more than one member to {entry}"
        );
        // While a released member (ordinal >= partition, new revision) is not Ready,
        // the plan holds at the live partition: no second member is released.
        let in_flight = members.iter().any(|(ordinal, revision, ready)| {
            *ordinal >= partition && *revision == REV_B && !*ready
        });
        if in_flight {
            assert_eq!(
                entry, partition,
                "partition {partition}: released while in flight"
            );
        }
    }
}

#[tokio::test]
async fn operator_restart_continues_from_the_live_partition() {
    let observer = FakeRolloutObserver::with(vec![(
        "search",
        live(
            1,
            REV_A,
            REV_B,
            &[(0, REV_A, true), (1, REV_B, true), (2, REV_B, true)],
        ),
    )]);

    let plan = plan_for(&observer, 1).await;
    let entry = *plan.partitions.0.get("search").expect("entry");

    assert_eq!(entry, 0);
    assert_ne!(entry, 3, "a restart must never render the replica count");
}

#[tokio::test]
async fn negative_control_constant_partition_fails_the_continuation() {
    let observer = FakeRolloutObserver::with(vec![(
        "search",
        live(
            1,
            REV_A,
            REV_B,
            &[(0, REV_A, true), (1, REV_B, true), (2, REV_B, true)],
        ),
    )]);
    let plan = plan_for(&observer, 1).await;

    let constant = RolloutPartitions(BTreeMap::from([("search".to_string(), 3)]));

    assert_ne!(constant, plan.partitions);
}

#[tokio::test]
async fn not_ready_member_holds_and_the_condition_names_the_reason() {
    let observer = FakeRolloutObserver::with(vec![(
        "search",
        live(
            2,
            REV_A,
            REV_B,
            &[(0, REV_A, true), (1, REV_A, true), (2, REV_B, false)],
        ),
    )]);

    let plan = plan_for(&observer, 1).await;

    assert_eq!(plan.partitions.0.get("search"), Some(&2));
    assert_eq!(plan.hold.as_deref(), Some("search: MemberNotReady"));

    let lumen = search_lumen();
    let facts = lumen.conditions(
        &ready_facts("search", 3),
        &json!({ ROLLOUT_HOLD_CONTEXT_KEY: "search: MemberNotReady" }),
    );
    let held = condition(&facts, "RolloutHeld");
    assert_eq!(held.status, ConditionStatus::False);
    assert_eq!(held.reason, "RolloutHeld");
    assert!(held.message.contains("MemberNotReady"));
}

#[tokio::test]
async fn no_hold_adds_no_rolloutheld_condition() {
    let lumen = search_lumen();

    let facts = lumen.conditions(&ready_facts("search", 3), &json!({}));

    assert!(facts.iter().all(|c| c.type_ != "RolloutHeld"));
}

#[tokio::test]
async fn observer_failure_fails_the_plan() {
    let observer = FakeRolloutObserver::failing();
    let lumen = search_lumen();

    let error = plan_rollout_partitions(&observer, &lumen)
        .await
        .expect_err("a failed read must fail the plan");

    assert!(error.to_string().contains("apiserver unavailable"));
}

#[tokio::test]
async fn missing_statefulset_gets_no_entry() {
    let observer = FakeRolloutObserver::with(vec![]);

    let plan = plan_for(&observer, 1).await;

    assert!(plan.partitions.0.is_empty());
    assert_eq!(plan.hold, None);
}

#[tokio::test]
async fn single_member_runtime_is_never_observed() {
    let observer = FakeRolloutObserver::with(vec![(
        "search",
        live(
            0,
            REV_A,
            REV_A,
            &[(0, REV_A, true), (1, REV_A, true), (2, REV_A, true)],
        ),
    )]);
    let lumen = hpa_test_lumen("search", "acme", 1, 1);

    let plan = plan_rollout_partitions(&observer, &lumen)
        .await
        .expect("plan");

    assert_eq!(plan, RolloutPlan::default());
    assert_eq!(*observer.calls.lock().unwrap(), 0);
}

#[tokio::test]
async fn each_shard_gets_its_own_entry() {
    let observer = FakeRolloutObserver::with(vec![
        (
            "search-s0",
            live(
                3,
                REV_A,
                REV_B,
                &[(0, REV_A, true), (1, REV_A, true), (2, REV_A, true)],
            ),
        ),
        (
            "search-s1",
            live(
                0,
                REV_A,
                REV_A,
                &[(0, REV_A, true), (1, REV_A, true), (2, REV_A, true)],
            ),
        ),
    ]);

    let plan = plan_for(&observer, 2).await;

    assert_eq!(
        plan.partitions,
        RolloutPartitions(BTreeMap::from([
            ("search-s0".to_string(), 2),
            ("search-s1".to_string(), 3),
        ]))
    );
}
