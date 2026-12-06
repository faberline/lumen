//! What the operator does with an existing PVC when a new `Lumen` of the same
//! name wants it.

use std::collections::BTreeMap;

use crate::application::render::{AUTHORITY_LABEL, MANAGER, RUNTIME_UID_LABEL};

/// The annotation a person sets on a PVC to allow adoption from one runtime uid.
pub const ADOPT_FROM_UID_ANNOTATION: &str = "lumen.faberline/adopt-from-uid";

const INSTANCE_LABEL: &str = "app.kubernetes.io/instance";

/// What to do with an existing PVC.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TakeoverDecision {
    /// The PVC already belongs to this runtime.
    Keep,
    /// Re-stamp the PVC with the labels in `restamp`.
    Adopt { restamp: BTreeMap<String, String> },
    /// Do not touch the PVC.
    Refuse { reason: String },
}

/// Decide what to do with a PVC that a new runtime of the same name wants.
///
/// Pure: no cluster call.
pub fn pvc_takeover(
    pvc_labels: &BTreeMap<String, String>,
    pvc_annotations: &BTreeMap<String, String>,
    instance: &str,
    new_uid: &str,
) -> TakeoverDecision {
    let instance_ok = pvc_labels.get(INSTANCE_LABEL).map(String::as_str) == Some(instance);
    let authority_ok = pvc_labels.get(AUTHORITY_LABEL).map(String::as_str) == Some(MANAGER);
    if !instance_ok || !authority_ok {
        return TakeoverDecision::Refuse {
            reason: "the PVC is not a data artifact of this instance stamped by the operator"
                .to_string(),
        };
    }

    if pvc_labels.get(RUNTIME_UID_LABEL).map(String::as_str) == Some(new_uid) {
        return TakeoverDecision::Keep;
    }

    let current = pvc_labels
        .get(RUNTIME_UID_LABEL)
        .map(String::as_str)
        .unwrap_or("");
    if current.is_empty() {
        return TakeoverDecision::Refuse {
            reason: "the PVC has no runtime uid label, so it is a partial or legacy artifact and is not adopted"
                .to_string(),
        };
    }

    if pvc_annotations
        .get(ADOPT_FROM_UID_ANNOTATION)
        .map(String::as_str)
        == Some(current)
    {
        return TakeoverDecision::Adopt {
            restamp: BTreeMap::from([(RUNTIME_UID_LABEL.to_string(), new_uid.to_string())]),
        };
    }

    TakeoverDecision::Refuse {
        reason: format!(
            "the PVC runtime uid differs from this runtime; to adopt it, set the annotation {ADOPT_FROM_UID_ANNOTATION} to the uid in the PVC runtime uid label"
        ),
    }
}

#[cfg(test)]
mod tests;
