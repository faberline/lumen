use super::*;
use crate::index::domain::capability_report::{
    binary_capabilities, MemberCapabilityReport, SEARCH_FACETS_V1,
};

fn converged() -> CapabilityReport {
    CapabilityReport::standalone()
}

fn two_members() -> Vec<String> {
    vec!["member-1".into(), "member-2".into()]
}

fn mixed() -> CapabilityReport {
    CapabilityReport::from_member_reports(
        &two_members(),
        &[
            MemberCapabilityReport::new("member-1", binary_capabilities(), false),
            MemberCapabilityReport::new("member-2", vec![], false),
        ],
    )
}

fn finalized() -> ActivationState {
    let mut s = ActivationState::new();
    s.finalize_compatibility(0).unwrap();
    s
}

#[test]
fn stale_generation_is_refused_and_leaves_state_unchanged() {
    let mut s = finalized();
    let before = s.clone();

    assert_eq!(
        s.activate(0, SEARCH_FACETS_V1, &converged()),
        Err(ActivationError::StaleGeneration {
            expected: 0,
            actual: 1
        })
    );
    assert_eq!(s, before);

    assert_eq!(
        s.finalize_compatibility(5),
        Err(ActivationError::StaleGeneration {
            expected: 5,
            actual: 1
        })
    );
    assert_eq!(
        s.finalize_durable_format(5),
        Err(ActivationError::StaleGeneration {
            expected: 5,
            actual: 1
        })
    );
    assert_eq!(
        s.rollback(5),
        Err(ActivationError::StaleGeneration {
            expected: 5,
            actual: 1
        })
    );
    assert_eq!(s, before);
}

#[test]
fn activation_before_finalization_is_refused() {
    let mut s = ActivationState::new();
    assert_eq!(
        s.activate(0, SEARCH_FACETS_V1, &converged()),
        Err(ActivationError::CompatibilityNotFinalized)
    );
    assert_eq!(s, ActivationState::new());
}

#[test]
fn activation_with_mixed_versions_is_refused() {
    let mut s = finalized();
    let before = s.clone();
    assert_eq!(
        s.activate(1, SEARCH_FACETS_V1, &mixed()),
        Err(ActivationError::NotConverged {
            capability: "search_facets_v1".into()
        })
    );
    assert_eq!(s.generation(), 1);
    assert!(!s.is_active(SEARCH_FACETS_V1));
    assert_eq!(s, before);
}

#[test]
fn activation_with_a_stale_missing_or_empty_report_is_refused() {
    let not_converged = Err(ActivationError::NotConverged {
        capability: "search_facets_v1".into(),
    });

    // (a) member-2 reports, but the report is stale.
    let stale = CapabilityReport::from_member_reports(
        &two_members(),
        &[
            MemberCapabilityReport::new("member-1", binary_capabilities(), false),
            MemberCapabilityReport::new("member-2", binary_capabilities(), true),
        ],
    );
    // (b) member-2 has no report at all.
    let missing = CapabilityReport::from_member_reports(
        &two_members(),
        &[MemberCapabilityReport::new(
            "member-1",
            binary_capabilities(),
            false,
        )],
    );
    // (c) no report at all.
    let empty = CapabilityReport::default();

    for report in [stale, missing, empty] {
        let mut s = finalized();
        let before = s.clone();
        assert_eq!(s.activate(1, SEARCH_FACETS_V1, &report), not_converged);
        assert_eq!(s, before);
    }
}

#[test]
fn activation_succeeds_when_converged_and_finalized() {
    let mut s = finalized();
    assert_eq!(s.activate(1, SEARCH_FACETS_V1, &converged()), Ok(()));
    assert!(s.is_active(SEARCH_FACETS_V1));
    assert_eq!(s.generation(), 2);
    assert_eq!(s.active_capabilities(), vec![SEARCH_FACETS_V1.to_string()]);
}

#[test]
fn rollback_before_durable_finalization_is_allowed() {
    let mut s = finalized();
    s.activate(1, SEARCH_FACETS_V1, &converged()).unwrap();
    assert_eq!(s.rollback(2), Ok(()));
    assert!(s.active_capabilities().is_empty());
    assert!(!s.compatibility_finalized());
    assert_eq!(s.generation(), 3);

    let mut fresh = ActivationState::new();
    assert_eq!(fresh.rollback(0), Ok(()));
    assert_eq!(fresh.generation(), 1);
}

#[test]
fn rollback_after_durable_finalization_is_refused() {
    let mut s = finalized();
    s.finalize_durable_format(1).unwrap();
    let before = s.clone();
    assert_eq!(
        s.rollback(2),
        Err(ActivationError::RollbackAfterDurableFinalization)
    );
    assert_eq!(s, before);
}

#[test]
fn finalization_order_and_repeats_are_refused() {
    let mut fresh = ActivationState::new();
    let before = fresh.clone();
    assert_eq!(
        fresh.finalize_durable_format(0),
        Err(ActivationError::CompatibilityNotFinalized)
    );
    assert_eq!(fresh, before);

    let mut s = finalized();
    let before = s.clone();
    assert_eq!(
        s.finalize_compatibility(1),
        Err(ActivationError::CompatibilityAlreadyFinalized)
    );
    assert_eq!(s, before);

    let mut durable = finalized();
    durable.finalize_durable_format(1).unwrap();
    let before = durable.clone();
    assert_eq!(
        durable.finalize_durable_format(2),
        Err(ActivationError::DurableFormatAlreadyFinalized)
    );
    assert_eq!(durable, before);
}

#[test]
fn error_texts_are_fixed() {
    assert_eq!(
        ActivationError::StaleGeneration {
            expected: 3,
            actual: 4
        }
        .to_string(),
        "stale generation: expected 3, state is at 4"
    );
    assert_eq!(
        ActivationError::CompatibilityNotFinalized.to_string(),
        "the effective compatibility version is not finalized"
    );
    assert_eq!(
        ActivationError::NotConverged {
            capability: "x".into()
        }
        .to_string(),
        "capability `x` is not supported by every expected member with a fresh report"
    );
    assert_eq!(
        ActivationError::CompatibilityAlreadyFinalized.to_string(),
        "the effective compatibility version is already finalized"
    );
    assert_eq!(
        ActivationError::DurableFormatAlreadyFinalized.to_string(),
        "the durable format is already finalized"
    );
    assert_eq!(
        ActivationError::RollbackAfterDurableFinalization.to_string(),
        "rollback is refused after the durable format is finalized"
    );
}

#[test]
fn from_parts_round_trips_the_getters() {
    let s = ActivationState::from_parts(7, ["a".to_string()], true, false);
    assert_eq!(s.generation(), 7);
    assert_eq!(s.active_capabilities(), vec!["a".to_string()]);
    assert!(s.compatibility_finalized());
    assert!(!s.durable_format_finalized());
}
