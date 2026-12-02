use super::*;

fn state(revision: u64) -> GenerationState {
    GenerationState { revision }
}

#[test]
fn active_reject_changes_neither() {
    let mut active = state(7);
    let mut shadow = state(7);
    let decision = decide_dual_write(&active, &shadow, Err("bad type".into()), Ok(()));
    assert_eq!(
        decision,
        DualDecision::Reject {
            generation: Generation::Active,
            reason: "bad type".into(),
        }
    );
    apply_dual_decision(&decision, &mut active, &mut shadow);
    assert_eq!(active.revision, 7);
    assert_eq!(shadow.revision, 7);
}

#[test]
fn shadow_reject_changes_neither() {
    let mut active = state(7);
    let mut shadow = state(7);
    let decision = decide_dual_write(&active, &shadow, Ok(()), Err("shadow full".into()));
    assert_eq!(
        decision,
        DualDecision::Reject {
            generation: Generation::Shadow,
            reason: "shadow full".into(),
        }
    );
    apply_dual_decision(&decision, &mut active, &mut shadow);
    assert_eq!(active.revision, 7);
    assert_eq!(shadow.revision, 7);
}

#[test]
fn both_reject_reports_active_first() {
    let active = state(7);
    let shadow = state(7);
    let decision = decide_dual_write(&active, &shadow, Err("a".into()), Err("s".into()));
    assert_eq!(
        decision,
        DualDecision::Reject {
            generation: Generation::Active,
            reason: "a".into(),
        }
    );
}

#[test]
fn both_accept_advance_both_to_the_same_revision() {
    let mut active = state(7);
    let mut shadow = state(7);
    let decision = decide_dual_write(&active, &shadow, Ok(()), Ok(()));
    assert_eq!(
        decision,
        DualDecision::Accept {
            next_revision_for_both: 8,
        }
    );
    apply_dual_decision(&decision, &mut active, &mut shadow);
    assert_eq!(active.revision, 8);
    assert_eq!(shadow.revision, 8);
}

#[test]
fn accept_uses_the_higher_revision_and_refuses_overflow() {
    let decision = decide_dual_write(&state(7), &state(9), Ok(()), Ok(()));
    assert_eq!(
        decision,
        DualDecision::Accept {
            next_revision_for_both: 10,
        }
    );

    let decision = decide_dual_write(&state(u64::MAX), &state(1), Ok(()), Ok(()));
    assert_eq!(
        decision,
        DualDecision::Reject {
            generation: Generation::Active,
            reason: "revision overflow".into(),
        }
    );
}

#[test]
fn delete_is_validated_like_a_write() {
    fn validate_delete(exists: bool) -> Result<(), String> {
        if exists {
            Ok(())
        } else {
            Err("document not found".to_string())
        }
    }

    let active = state(7);
    let shadow = state(7);

    let decision = decide_dual_write(
        &active,
        &shadow,
        validate_delete(true),
        validate_delete(false),
    );
    assert_eq!(
        decision,
        DualDecision::Reject {
            generation: Generation::Shadow,
            reason: "document not found".into(),
        }
    );

    let decision = decide_dual_write(
        &active,
        &shadow,
        validate_delete(true),
        validate_delete(true),
    );
    assert_eq!(
        decision,
        DualDecision::Accept {
            next_revision_for_both: 8,
        }
    );
}

#[test]
fn active_only_application_would_diverge() {
    // Negative control: a caller that applies only the Active result.
    fn apply_active_only(active: Result<(), String>, active_state: &mut GenerationState) {
        if active.is_ok() {
            active_state.revision += 1;
        }
    }

    let mut active = state(7);
    let shadow = state(7);
    apply_active_only(Ok(()), &mut active);
    assert_ne!(active.revision, shadow.revision);

    // The full decision holds the gate: Shadow rejects, so neither advances.
    let mut active = state(7);
    let mut shadow = state(7);
    let decision = decide_dual_write(&active, &shadow, Ok(()), Err("shadow full".into()));
    apply_dual_decision(&decision, &mut active, &mut shadow);
    assert_eq!(active.revision, 7);
    assert_eq!(shadow.revision, 7);
}
