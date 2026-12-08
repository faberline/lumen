//! Capability activation for a fleet (#503): turns the member reports that the
//! reconcile loop caches into an activation state, and stores that state in
//! the `Lumen` status. No I/O, no async.
//!
//! A member that is missing or stale counts as unsupported, so no capability
//! activates while it lasts. The activation rules live in
//! `lumen-index` (`ActivationState`, `CapabilityReport`); this module only
//! builds their inputs and stores their result.

use std::collections::BTreeMap;

use lumen_index::index::domain::capability_activation::{ActivationError, ActivationState};
use lumen_index::index::domain::capability_report::{
    binary_capabilities, CapabilityReport, MemberCapabilityReport,
};

use super::member_versions::{MemberVersionReport, MEMBER_REPORT_STALE_AFTER_SECS};
use super::status::LumenCapabilityActivationStatus;

/// Turn the cached reports into one capability report per expected member, in
/// the order of `expected`. The newest report of a name wins. A name with no
/// report, or a report older than [`MEMBER_REPORT_STALE_AFTER_SECS`], is stale.
pub fn member_capability_reports(
    expected: &[String],
    reports: &[MemberVersionReport],
    now_secs: u64,
) -> Vec<MemberCapabilityReport> {
    let mut newest: BTreeMap<&str, &MemberVersionReport> = BTreeMap::new();
    for report in reports {
        let replace = match newest.get(report.name.as_str()) {
            Some(current) => report.observed_at_secs > current.observed_at_secs,
            None => true,
        };
        if replace {
            newest.insert(report.name.as_str(), report);
        }
    }

    expected
        .iter()
        .map(|name| match newest.get(name.as_str()) {
            None => MemberCapabilityReport::new(name.clone(), Vec::new(), true),
            Some(report) => {
                let stale = now_secs.saturating_sub(report.observed_at_secs)
                    > MEMBER_REPORT_STALE_AFTER_SECS;
                MemberCapabilityReport::new(name.clone(), report.capabilities.clone(), stale)
            }
        })
        .collect()
}

/// The state after one activation pass, and the refusal that stopped it, if any.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivationOutcome {
    pub state: ActivationState,
    pub refusal: Option<ActivationError>,
}

/// Finalize the compatibility version once every expected member has a fresh
/// report, then activate each binary capability that every member supports.
/// Every step is a compare-and-swap on the generation, so a refused step leaves
/// the state unchanged. The durable format and rollback are not touched here.
pub fn drive_activation(
    mut state: ActivationState,
    expected_generation: u64,
    expected: &[String],
    reports: &[MemberVersionReport],
    now_secs: u64,
) -> ActivationOutcome {
    let member_reports = member_capability_reports(expected, reports, now_secs);
    let report = CapabilityReport::from_member_reports(expected, &member_reports);
    let mut generation = expected_generation;

    if !state.compatibility_finalized() {
        let all_fresh = !expected.is_empty() && member_reports.iter().all(|m| !m.is_stale);
        if !all_fresh {
            return ActivationOutcome {
                state,
                refusal: Some(ActivationError::CompatibilityNotFinalized),
            };
        }
        if let Err(refusal) = state.finalize_compatibility(generation) {
            return ActivationOutcome {
                state,
                refusal: Some(refusal),
            };
        }
        generation = state.generation();
    }

    for capability in binary_capabilities() {
        if state.is_active(&capability) {
            continue;
        }
        if let Err(refusal) = state.activate(generation, &capability, &report) {
            return ActivationOutcome {
                state,
                refusal: Some(refusal),
            };
        }
        generation = state.generation();
    }

    ActivationOutcome {
        state,
        refusal: None,
    }
}

/// The activation state that a stored status describes. No status gives the
/// initial state.
pub fn state_from_status(status: Option<&LumenCapabilityActivationStatus>) -> ActivationState {
    match status {
        None => ActivationState::new(),
        Some(stored) => ActivationState::from_parts(
            stored.generation,
            stored.active_capabilities.iter().cloned(),
            stored.compatibility_finalized,
            stored.durable_format_finalized,
        ),
    }
}

/// The status that stores an outcome.
pub fn status_from_outcome(outcome: &ActivationOutcome) -> LumenCapabilityActivationStatus {
    LumenCapabilityActivationStatus {
        generation: outcome.state.generation(),
        active_capabilities: outcome.state.active_capabilities(),
        compatibility_finalized: outcome.state.compatibility_finalized(),
        durable_format_finalized: outcome.state.durable_format_finalized(),
        refusal: outcome.refusal.as_ref().map(|e| e.to_string()),
    }
}

/// One reconcile pass: read the stored state, drive activation from it, and
/// return the status to write. Pure, so the same inputs give the same status.
pub fn drive_activation_status(
    previous: Option<&LumenCapabilityActivationStatus>,
    expected: &[String],
    reports: &[MemberVersionReport],
    now_secs: u64,
) -> LumenCapabilityActivationStatus {
    let state = state_from_status(previous);
    let generation = state.generation();
    status_from_outcome(&drive_activation(
        state, generation, expected, reports, now_secs,
    ))
}

#[cfg(test)]
mod tests;
