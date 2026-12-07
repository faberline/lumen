use std::collections::BTreeMap;

use super::{plan_partition, MemberFact, StatefulSetFacts};

/// Build the facts of one StatefulSet. Each member tuple is (ordinal, revision, ready).
/// Generation and observed generation are both 2.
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

/// Three replicas, partition 2, current `rev-a`, update `rev-b`.
fn base(members: &[(u32, &str, bool)]) -> StatefulSetFacts {
    facts(3, 2, "rev-a", "rev-b", members)
}

fn all_healthy() -> BTreeMap<u32, bool> {
    healthy(&[(0, true), (1, true), (2, true)])
}

#[test]
fn pod_loss_holds() {
    let f = base(&[(0, "rev-a", true), (1, "rev-a", true)]);
    let plan = plan_partition(&f, &all_healthy(), false);
    assert!(plan.hold.is_some());
    assert_eq!(plan.partition, 2);
}

#[test]
fn drain_holds() {
    let f = base(&[(0, "rev-a", true), (1, "rev-a", false), (2, "rev-b", false)]);
    let plan = plan_partition(&f, &all_healthy(), false);
    assert!(plan.hold.is_some());
    assert_eq!(plan.partition, 2);
}

#[test]
fn zone_impairment_holds() {
    let zone_health = healthy(&[(0, true), (1, false), (2, false)]);

    let not_ready = base(&[(0, "rev-a", true), (1, "rev-a", false), (2, "rev-b", false)]);
    let plan = plan_partition(&not_ready, &zone_health, false);
    assert!(plan.hold.is_some());
    assert_eq!(plan.partition, 2);

    let ready_but_unhealthy = base(&[(0, "rev-a", true), (1, "rev-a", true), (2, "rev-b", true)]);
    let plan = plan_partition(&ready_but_unhealthy, &zone_health, false);
    assert!(plan.hold.is_some());
    assert_eq!(plan.partition, 2);
}

#[test]
fn manual_pause_holds() {
    let f = base(&[(0, "rev-a", true), (1, "rev-a", true), (2, "rev-b", true)]);
    let plan = plan_partition(&f, &all_healthy(), true);
    assert!(plan.hold.is_some());
    assert_eq!(plan.partition, 2);
}

#[test]
fn recovery_releases_next_member() {
    let lost = base(&[(0, "rev-a", true), (1, "rev-a", true)]);
    let held = plan_partition(&lost, &all_healthy(), false);
    assert!(held.hold.is_some());

    let repaired = base(&[(0, "rev-a", true), (1, "rev-a", true), (2, "rev-b", true)]);
    let plan = plan_partition(&repaired, &all_healthy(), false);
    assert_eq!(plan.hold, None);
    assert_eq!(plan.partition, 1);
}

#[test]
fn operator_restart_same_facts_same_plan() {
    let f = facts(
        3,
        1,
        "rev-a",
        "rev-b",
        &[(0, "rev-a", true), (1, "rev-b", true), (2, "rev-b", true)],
    );
    let first = plan_partition(&f, &all_healthy(), false);
    let second = plan_partition(&f, &all_healthy(), false);
    assert_eq!(first, second);
    assert!(first.partition <= 1);
    assert_ne!(first.partition, 3);
}

#[test]
fn negative_control_unready_released_member_never_lowers_partition() {
    let f = base(&[(0, "rev-a", true), (1, "rev-a", true), (2, "rev-b", false)]);
    let plan = plan_partition(&f, &all_healthy(), false);
    assert!(plan.partition >= f.partition);
    assert!(plan.hold.is_some());
}
