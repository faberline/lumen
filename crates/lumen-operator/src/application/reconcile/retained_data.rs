//! The retained-data takeover (#33, child 2): before the serving StatefulSet is
//! applied, decide what to do with the PVCs that an earlier `Lumen` of the same
//! name left behind. Every PVC is decided first. One refusal refuses the apply
//! as a whole, and then no PVC is patched.

use std::collections::BTreeMap;

use crate::domain::lumen_spec::retention::{
    pvc_takeover, TakeoverDecision, ADOPT_FROM_UID_ANNOTATION,
};
use crate::domain::lumen_spec::Lumen;

/// A PVC of this instance, as the cluster reports it.
#[derive(Clone, Debug)]
pub struct RetainedPvc {
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
}

/// Seam for the takeover's cluster side effects, abstracted the same way the
/// access policy is, so the decision is testable without an API server.
#[async_trait::async_trait]
pub trait RetainedDataControl: Send + Sync {
    /// The PVCs of `namespace` whose instance label is `instance`. Only these
    /// are ever considered.
    async fn list_pvcs(&self, namespace: &str, instance: &str) -> anyhow::Result<Vec<RetainedPvc>>;

    /// Re-stamp one PVC with the labels in `restamp` and remove the adopt
    /// annotation.
    async fn adopt_pvc(
        &self,
        namespace: &str,
        name: &str,
        restamp: &BTreeMap<String, String>,
    ) -> anyhow::Result<()>;
}

/// Why the apply is refused for this pass. `reason` is one of `UidMismatch`,
/// `NotOperatorData` or `CheckFailed`; it names the condition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetainedDataVerdict {
    pub reason: &'static str,
    pub message: String,
}

/// Decide and apply the takeover for `lumen`'s retained PVCs.
///
/// Returns `None` when the StatefulSet may be applied: no PVC refuses, and each
/// adoptable PVC is re-stamped. Returns the refusal otherwise, and then no PVC
/// is patched. A `Lumen` with no uid skips the check.
pub async fn apply_retained_data_takeover(
    control: &dyn RetainedDataControl,
    lumen: &Lumen,
) -> Option<RetainedDataVerdict> {
    let uid = lumen.metadata.uid.as_deref()?;
    let namespace = lumen
        .metadata
        .namespace
        .clone()
        .unwrap_or_else(|| "default".to_string());
    let instance = lumen
        .metadata
        .name
        .clone()
        // The same default as `render::instance`, whose constant is private.
        .unwrap_or_else(|| "lumen".to_string());

    let pvcs = match control.list_pvcs(&namespace, &instance).await {
        Ok(pvcs) => pvcs,
        Err(err) => {
            return Some(RetainedDataVerdict {
                reason: "CheckFailed",
                message: format!("list the retained PVCs of {instance}: {err}"),
            })
        }
    };

    // Decide every PVC before the first patch: a refusal anywhere patches none.
    let mut decisions = Vec::with_capacity(pvcs.len());
    let mut refusals = Vec::new();
    for pvc in pvcs {
        let decision = pvc_takeover(&pvc.labels, &pvc.annotations, &instance, uid);
        if let TakeoverDecision::Refuse { reason } = &decision {
            refusals.push(format!("PVC {}: {reason}", pvc.name));
        }
        decisions.push((pvc.name, decision));
    }
    if !refusals.is_empty() {
        let reason = if decisions.iter().all(|(_, decision)| match decision {
            TakeoverDecision::Refuse { reason } => reason.contains(ADOPT_FROM_UID_ANNOTATION),
            _ => true,
        }) {
            "UidMismatch"
        } else {
            "NotOperatorData"
        };
        for refusal in &refusals {
            tracing::warn!(refusal = %refusal, "retained data: apply refused");
        }
        return Some(RetainedDataVerdict {
            reason,
            message: refusals.join("; "),
        });
    }

    for (name, decision) in decisions {
        if let TakeoverDecision::Adopt { restamp } = decision {
            if let Err(err) = control.adopt_pvc(&namespace, &name, &restamp).await {
                return Some(RetainedDataVerdict {
                    reason: "CheckFailed",
                    message: format!("adopt PVC {name}: {err}"),
                });
            }
        }
    }
    None
}
