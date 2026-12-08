use lumen_index::index::domain::capability_activation::{ActivationError, ActivationState};
use lumen_index::index::domain::capability_report::{MemberCapabilityReport, SEARCH_FACETS_V1};

use super::*;
use crate::domain::lumen_spec::member_versions::{
    MemberVersionReport, MEMBER_REPORT_STALE_AFTER_SECS,
};

const NOW: u64 = 1_000_000;
const CAP: &str = SEARCH_FACETS_V1;

fn expected() -> Vec<String> {
    vec!["search-0".to_string(), "search-1".to_string()]
}

fn rep(name: &str, caps: &[&str], observed_at_secs: u64) -> MemberVersionReport {
    MemberVersionReport {
        name: name.to_string(),
        version: "0.7.0".to_string(),
        capabilities: caps.iter().map(|c| c.to_string()).collect(),
        compatibility_version: "0.2".to_string(),
        observed_at_secs,
    }
}

fn converged() -> Vec<MemberVersionReport> {
    vec![rep("search-0", &[CAP], NOW), rep("search-1", &[CAP], NOW)]
}

#[test]
fn converged_cluster_activates_every_binary_capability() {
    let out = drive_activation(ActivationState::new(), 0, &expected(), &converged(), NOW);
    assert!(out.state.compatibility_finalized());
    assert_eq!(out.state.active_capabilities(), vec![CAP.to_string()]);
    assert_eq!(out.refusal, None);
    assert_eq!(out.state.generation(), 2);
    // A resolved refusal is sent as an explicit null, never left out of the merge patch.
    let status = serde_json::to_value(status_from_outcome(&out)).unwrap();
    assert!(
        status["refusal"].is_null() && status.get("refusal").is_some(),
        "{status}"
    );
}

#[test]
fn missing_member_is_stale_and_activation_is_refused() {
    let reports = vec![rep("search-0", &[CAP], NOW)];
    let members = member_capability_reports(&expected(), &reports, NOW);
    assert_eq!(
        members[1],
        MemberCapabilityReport::new("search-1", Vec::new(), true)
    );

    let seed = ActivationState::from_parts(1, Vec::<String>::new(), true, false);
    let out = drive_activation(seed, 1, &expected(), &reports, NOW);
    assert_eq!(
        out.refusal,
        Some(ActivationError::NotConverged {
            capability: CAP.to_string()
        })
    );
    assert!(out.state.active_capabilities().is_empty());
    assert_eq!(out.state.generation(), 1);
}

#[test]
fn stale_report_is_unsupported_and_activation_is_refused() {
    let reports = vec![
        rep("search-0", &[CAP], NOW),
        rep("search-1", &[CAP], NOW - MEMBER_REPORT_STALE_AFTER_SECS - 1),
    ];
    let seed = ActivationState::from_parts(1, Vec::<String>::new(), true, false);
    let out = drive_activation(seed.clone(), 1, &expected(), &reports, NOW);
    assert_eq!(
        out.refusal,
        Some(ActivationError::NotConverged {
            capability: CAP.to_string()
        })
    );
    assert_eq!(out.state, seed);

    // The boundary: exactly MEMBER_REPORT_STALE_AFTER_SECS old is not stale.
    let boundary = vec![
        rep("search-0", &[CAP], NOW),
        rep("search-1", &[CAP], NOW - MEMBER_REPORT_STALE_AFTER_SECS),
    ];
    let out = drive_activation(ActivationState::new(), 0, &expected(), &boundary, NOW);
    assert_eq!(out.refusal, None);
    assert_eq!(out.state.active_capabilities(), vec![CAP.to_string()]);
}

#[test]
fn mixed_version_cluster_is_refused_with_the_stable_error_and_nothing_activates() {
    let reports = vec![rep("search-0", &[CAP], NOW), rep("search-1", &[], NOW)];
    let out = drive_activation(ActivationState::new(), 0, &expected(), &reports, NOW);
    assert!(out.state.compatibility_finalized());
    assert_eq!(out.state.generation(), 1);
    assert!(out.state.active_capabilities().is_empty());
    assert!(matches!(
        out.refusal,
        Some(ActivationError::NotConverged { .. })
    ));
    let status = status_from_outcome(&out);
    assert_eq!(
        status.refusal,
        Some(
            "capability `search_facets_v1` is not supported by every expected member with a fresh report"
                .to_string()
        )
    );
}

#[test]
fn unfinalized_cluster_with_a_stale_member_reports_compatibility_not_finalized() {
    let reports = vec![
        rep("search-0", &[CAP], NOW),
        rep("search-1", &[CAP], NOW - 121),
    ];
    let out = drive_activation(ActivationState::new(), 0, &expected(), &reports, NOW);
    assert_eq!(
        out.refusal,
        Some(ActivationError::CompatibilityNotFinalized)
    );
    assert_eq!(out.state.generation(), 0);
    assert!(!out.state.compatibility_finalized());
}

#[test]
fn stale_generation_from_a_concurrent_reconcile_is_refused_and_leaves_state_unchanged() {
    let seed = ActivationState::from_parts(3, Vec::<String>::new(), true, false);
    let out = drive_activation(seed.clone(), 2, &expected(), &converged(), NOW);
    assert_eq!(
        out.refusal,
        Some(ActivationError::StaleGeneration {
            expected: 2,
            actual: 3
        })
    );
    assert_eq!(out.state, seed);
}

#[test]
fn an_already_active_capability_causes_no_new_generation() {
    let seed = ActivationState::from_parts(2, vec![CAP.to_string()], true, false);
    let out = drive_activation(seed, 2, &expected(), &converged(), NOW);
    assert_eq!(out.state.generation(), 2);
    assert_eq!(out.refusal, None);
}

#[test]
fn state_round_trips_through_the_status() {
    let out = drive_activation(ActivationState::new(), 0, &expected(), &converged(), NOW);
    let status = status_from_outcome(&out);
    assert_eq!(state_from_status(Some(&status)), out.state);
    assert_eq!(state_from_status(None), ActivationState::new());
}

#[test]
fn newest_report_per_member_wins() {
    let reports = vec![
        rep("search-0", &[], NOW - 5),
        rep("search-0", &[CAP], NOW),
        rep("search-1", &[CAP], NOW),
    ];
    let members = member_capability_reports(&expected(), &reports, NOW);
    assert_eq!(
        members[0],
        MemberCapabilityReport::new("search-0", vec![CAP.to_string()], false)
    );
}
