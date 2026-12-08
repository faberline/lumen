//! What the plan hook found — a missing Raft peer identity (#2890), a refused
//! auth-delegator binding (#2876) or an access Role and RoleBinding that did
//! not converge (#51) — and the reconcile-context keys that carry each verdict
//! to the condition projection.

use crate::application::render;
use crate::domain::lumen_spec::Lumen;

/// Why this replicated instance has no usable Raft peer identity, if it has
/// none (#2890 R4).
///
/// `Some(_)` is a fail-closed verdict: a `replicasPerShard > 1` instance whose
/// `spec.peerTlsSecret` is unset.
///
/// Single-replica instances run no consensus link and are always `None`: there
/// is no peer to authenticate.
pub(super) fn check_peer_identity(lumen: &Lumen) -> Option<String> {
    if !lumen.spec.peer_identity_required() {
        return None;
    }
    if lumen.spec.peer_tls_secret.is_none() {
        return Some(format!(
            "replicasPerShard={} requires spec.peerTlsSecret naming a Secret with {}; \
             replicated Raft traffic has no plaintext fallback",
            lumen.spec.replicas_per_shard,
            render::PEER_TLS_KEYS.join(", ")
        ));
    }
    None
}

/// The reconcile-context key carrying [`apply_auth_delegator_binding`]'s
/// verdict from the plan hook to the condition projection (#2876).
///
/// [`apply_auth_delegator_binding`]: crate::application::reconcile::auth_delegator::apply_auth_delegator_binding
pub(super) const AUTH_DELEGATION_CONTEXT_KEY: &str = "authDelegationError";

/// The reconcile-context key carrying `apply_access_policy`'s verdict (#51).
pub(super) const ACCESS_POLICY_CONTEXT_KEY: &str = "accessPolicyError";

/// The same channel for [`check_peer_identity`]'s verdict (#2890). Same reason:
/// the check is a Secret read, and `observe` is I/O-free by contract.
///
/// Public so the render-gate tests project a condition through the key the
/// reconcile loop actually writes, rather than a string literal that would keep
/// passing after a rename.
pub const PEER_IDENTITY_CONTEXT_KEY: &str = "peerIdentityError";

/// Read that verdict back out. Absent key = peer identity is satisfied (or not
/// required).
pub(super) fn peer_identity_error(context: &serde_json::Value) -> Option<String> {
    context
        .get(PEER_IDENTITY_CONTEXT_KEY)?
        .as_str()
        .map(str::to_string)
}

/// The same channel for the capacity verdict (#2601 conditions). Public so the
/// condition tests project through the key the reconcile loop writes, not a
/// string literal.
pub const CAPACITY_CONTEXT_KEY: &str = "capacityError";

/// Read the capacity refusal back out. Absent key = the capacity profile
/// resolved.
pub(super) fn capacity_error(context: &serde_json::Value) -> Option<String> {
    context
        .get(CAPACITY_CONTEXT_KEY)?
        .as_str()
        .map(str::to_string)
}

/// The reconcile-context keys carrying the retained-data verdict (#33 child 2):
/// the message, and the reason that names the condition.
pub(super) const RETAINED_DATA_CONTEXT_KEY: &str = "retainedDataError";
pub(super) const RETAINED_DATA_REASON_CONTEXT_KEY: &str = "retainedDataReason";

/// Read the retained-data refusal back out as `(reason, message)`. Absent key =
/// no retained PVC refuses the apply. A message without a reason is a refusal
/// of an operator-data artifact, the same as `NotOperatorData`.
pub(super) fn retained_data_verdict(context: &serde_json::Value) -> Option<(String, String)> {
    let message = context
        .get(RETAINED_DATA_CONTEXT_KEY)?
        .as_str()?
        .to_string();
    let reason = context
        .get(RETAINED_DATA_REASON_CONTEXT_KEY)
        .and_then(serde_json::Value::as_str)
        .unwrap_or("NotOperatorData")
        .to_string();
    Some((reason, message))
}

/// The reconcile-context key carrying the rollout hold of the live read (#540).
pub(super) const ROLLOUT_HOLD_CONTEXT_KEY: &str = "rolloutHold";

/// Read the rollout hold back out. Absent key = no StatefulSet holds.
pub(super) fn rollout_hold(context: &serde_json::Value) -> Option<String> {
    context
        .get(ROLLOUT_HOLD_CONTEXT_KEY)?
        .as_str()
        .map(str::to_string)
}

/// Read that verdict back out. Absent key = the binding applied.
pub(super) fn auth_delegation_error(context: &serde_json::Value) -> Option<String> {
    context
        .get(AUTH_DELEGATION_CONTEXT_KEY)?
        .as_str()
        .map(str::to_string)
}

/// Read that verdict back out. Absent key = the access policy converged (or is
/// not declared).
pub(super) fn access_policy_error(context: &serde_json::Value) -> Option<String> {
    context
        .get(ACCESS_POLICY_CONTEXT_KEY)?
        .as_str()
        .map(str::to_string)
}
