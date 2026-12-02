//! Pure decision for a write or a delete that must apply to both the Active
//! and the Shadow generation of a rebuild, or to neither.
//!
//! No I/O and no engine code: the caller passes in the validation result of
//! each generation and the current revision of each generation.

/// The two generations of a rebuild.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Generation {
    Active,
    Shadow,
}

/// The revision of one generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GenerationState {
    pub revision: u64,
}

/// The outcome of validating one write or delete against both generations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DualDecision {
    Accept {
        next_revision_for_both: u64,
    },
    Reject {
        generation: Generation,
        reason: String,
    },
}

/// Decides whether a write or a delete applies to both generations.
///
/// `active` and `shadow` are the validation results of each generation.
/// When both reject, Active is reported first.
pub fn decide_dual_write(
    active_state: &GenerationState,
    shadow_state: &GenerationState,
    active: Result<(), String>,
    shadow: Result<(), String>,
) -> DualDecision {
    if let Err(reason) = active {
        return DualDecision::Reject {
            generation: Generation::Active,
            reason,
        };
    }
    if let Err(reason) = shadow {
        return DualDecision::Reject {
            generation: Generation::Shadow,
            reason,
        };
    }
    let base = active_state.revision.max(shadow_state.revision);
    match base.checked_add(1) {
        Some(next) => DualDecision::Accept {
            next_revision_for_both: next,
        },
        None => DualDecision::Reject {
            generation: Generation::Active,
            reason: "revision overflow".to_string(),
        },
    }
}

/// Applies a decision to both generation states.
///
/// `Accept` sets both revisions to the decided value. `Reject` changes neither.
pub fn apply_dual_decision(
    decision: &DualDecision,
    active_state: &mut GenerationState,
    shadow_state: &mut GenerationState,
) {
    if let DualDecision::Accept {
        next_revision_for_both,
    } = decision
    {
        active_state.revision = *next_revision_for_both;
        shadow_state.revision = *next_revision_for_both;
    }
}

#[cfg(test)]
mod tests;
