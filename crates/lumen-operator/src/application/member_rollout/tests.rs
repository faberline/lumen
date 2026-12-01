use std::collections::BTreeMap;

use service_k8s::rollout::HoldReason;

use super::{plan_partition, MemberFact, PartitionPlan, StatefulSetFacts};

/// Build the facts of one StatefulSet. Each member tuple is (ordinal, revision, ready).
/// Generation and observed generation are both 2 unless a test changes them.
fn facts(
    replicas: u32,
    partition: u32,
    current: &str,
    update: &str,
    members: &[(u32, &str, bool)],
) -> StatefulSetFacts {
    StatefulSetFacts {
        replicas,
        generation: 2,
        observed_generation: 2,
        current_revision: current.to_string(),
        update_revision: update.to_string(),
        partition,
        members: members
            .iter()
            .map(|&(ordinal, revision, ready)| MemberFact {
                ordinal,
                revision: revision.to_string(),
                ready,
            })
            .collect(),
    }
}

/// Application health per ordinal.
fn healthy(pairs: &[(u32, bool)]) -> BTreeMap<u32, bool> {
    pairs.iter().copied().collect()
}

#[test]
fn steady_state_renders_partition_equal_to_replicas() {
    let f = facts(
        3,
        0,
        "rev-b",
        "rev-b",
        &[(0, "rev-b", true), (1, "rev-b", true), (2, "rev-b", true)],
    );
    let h = healthy(&[(0, true), (1, true), (2, true)]);
    assert_eq!(
        plan_partition(&f, &h, false),
        PartitionPlan {
            partition: 3,
            hold: None
        }
    );
}

#[test]
fn new_revision_releases_the_highest_ordinal_first() {
    let f = facts(
        3,
        3,
        "rev-a",
        "rev-b",
        &[(0, "rev-a", true), (1, "rev-a", true), (2, "rev-a", true)],
    );
    let h = healthy(&[(0, true), (1, true), (2, true)]);
    assert_eq!(
        plan_partition(&f, &h, false),
        PartitionPlan {
            partition: 2,
            hold: None
        }
    );
}

#[test]
fn releases_one_member_at_a_time() {
    let h = healthy(&[(0, true), (1, true), (2, true)]);

    // Member 2 is updated, ready and healthy: release member 1.
    let ready = facts(
        3,
        2,
        "rev-a",
        "rev-b",
        &[(0, "rev-a", true), (1, "rev-a", true), (2, "rev-b", true)],
    );
    assert_eq!(
        plan_partition(&ready, &h, false),
        PartitionPlan {
            partition: 1,
            hold: None
        }
    );

    // Member 2 is updated but not ready: hold at partition 2.
    let not_ready = facts(
        3,
        2,
        "rev-a",
        "rev-b",
        &[(0, "rev-a", true), (1, "rev-a", true), (2, "rev-b", false)],
    );
    assert_eq!(
        plan_partition(&not_ready, &h, false),
        PartitionPlan {
            partition: 2,
            hold: Some(HoldReason::MemberNotReady)
        }
    );
}

#[test]
fn unhealthy_member_holds() {
    let f = facts(
        3,
        2,
        "rev-a",
        "rev-b",
        &[(0, "rev-a", true), (1, "rev-a", true), (2, "rev-b", true)],
    );
    let h = healthy(&[(0, true), (1, true), (2, false)]);
    assert_eq!(
        plan_partition(&f, &h, false),
        PartitionPlan {
            partition: 2,
            hold: Some(HoldReason::MemberUnhealthy)
        }
    );
}

#[test]
fn generation_mismatch_holds() {
    let mut f = facts(
        3,
        2,
        "rev-a",
        "rev-b",
        &[(0, "rev-a", true), (1, "rev-a", true), (2, "rev-b", true)],
    );
    f.generation = 3;
    f.observed_generation = 2;
    let h = healthy(&[(0, true), (1, true), (2, true)]);
    assert_eq!(
        plan_partition(&f, &h, false),
        PartitionPlan {
            partition: 2,
            hold: Some(HoldReason::GenerationMismatch)
        }
    );
}

#[test]
fn paused_holds() {
    let f = facts(
        3,
        2,
        "rev-a",
        "rev-b",
        &[(0, "rev-a", true), (1, "rev-a", true), (2, "rev-b", true)],
    );
    let h = healthy(&[(0, true), (1, true), (2, true)]);
    assert_eq!(
        plan_partition(&f, &h, true),
        PartitionPlan {
            partition: 2,
            hold: Some(HoldReason::Paused)
        }
    );
}

#[test]
fn restart_safe_continuation() {
    let h = healthy(&[(0, true), (1, true), (2, true)]);

    // The same facts give the same plan every time: no memory is kept.
    let f = facts(
        3,
        1,
        "rev-a",
        "rev-b",
        &[(0, "rev-a", true), (1, "rev-b", true), (2, "rev-b", true)],
    );
    assert_eq!(plan_partition(&f, &h, false), plan_partition(&f, &h, false));

    // A rollout that is already past the highest ordinal continues from its
    // partition: it goes to 0 and does not reset to `replicas`.
    assert_eq!(
        plan_partition(&f, &h, false),
        PartitionPlan {
            partition: 0,
            hold: None
        }
    );
}

#[test]
fn negative_control_two_members_in_flight_holds() {
    // Members 1 and 2 both still run rev-a: the decision must hold.
    // A decision that ignores in-flight members does not hold here.
    let f = facts(
        3,
        1,
        "rev-a",
        "rev-b",
        &[(0, "rev-a", true), (1, "rev-a", true), (2, "rev-a", true)],
    );
    let h = healthy(&[(0, true), (1, true), (2, true)]);
    let plan = plan_partition(&f, &h, false);
    assert_eq!(plan.hold, Some(HoldReason::MultipleMembersInFlight));
    assert_eq!(plan.partition, 1);
}
