use std::collections::BTreeMap;
use std::sync::Mutex;

use serde_json::json;
use service_k8s::{ConditionStatus, ManagedService};

use crate::application::reconcile::plan_verdicts::{
    RETAINED_DATA_CONTEXT_KEY, RETAINED_DATA_REASON_CONTEXT_KEY,
};
use crate::application::reconcile::retained_data::{
    apply_retained_data_takeover, RetainedDataControl, RetainedPvc,
};
use crate::application::reconcile::tests::hpa::hpa_test_lumen;
use crate::application::reconcile::tests::{condition, ready_facts};
use crate::application::render::{AUTHORITY_LABEL, MANAGER, RUNTIME_UID_LABEL};
use crate::domain::lumen_spec::retention::ADOPT_FROM_UID_ANNOTATION;
use crate::domain::lumen_spec::Lumen;

const INSTANCE_LABEL: &str = "app.kubernetes.io/instance";

/// One `adopt_pvc` call: `(namespace, name, restamp)`.
type Adoption = (String, String, BTreeMap<String, String>);

/// In-memory [`RetainedDataControl`]. `list_pvcs` models the label selector:
/// it returns only the PVCs of the asked namespace whose instance label equals
/// the asked instance. Every `adopt_pvc` call is recorded.
#[derive(Default)]
struct FakeRetainedDataControl {
    pvcs: Mutex<Vec<(String, RetainedPvc)>>,
    adopted: Mutex<Vec<Adoption>>,
    list_calls: Mutex<Vec<(String, String)>>,
    list_fails: bool,
}

impl FakeRetainedDataControl {
    fn seeded(entries: Vec<(&str, RetainedPvc)>) -> Self {
        let control = Self::default();
        for (namespace, pvc) in entries {
            control
                .pvcs
                .lock()
                .unwrap()
                .push((namespace.to_string(), pvc));
        }
        control
    }
}

#[async_trait::async_trait]
impl RetainedDataControl for FakeRetainedDataControl {
    async fn list_pvcs(&self, namespace: &str, instance: &str) -> anyhow::Result<Vec<RetainedPvc>> {
        self.list_calls
            .lock()
            .unwrap()
            .push((namespace.to_string(), instance.to_string()));
        if self.list_fails {
            anyhow::bail!("persistentvolumeclaims is forbidden");
        }
        Ok(self
            .pvcs
            .lock()
            .unwrap()
            .iter()
            .filter(|(ns, pvc)| {
                ns == namespace
                    && pvc.labels.get(INSTANCE_LABEL).map(String::as_str) == Some(instance)
            })
            .map(|(_, pvc)| pvc.clone())
            .collect())
    }

    async fn adopt_pvc(
        &self,
        namespace: &str,
        name: &str,
        restamp: &BTreeMap<String, String>,
    ) -> anyhow::Result<()> {
        self.adopted.lock().unwrap().push((
            namespace.to_string(),
            name.to_string(),
            restamp.clone(),
        ));
        Ok(())
    }
}

/// A PVC as the cluster holds it: instance label, optional authority label,
/// optional runtime uid label, optional adopt annotation.
fn pvc(
    name: &str,
    instance: &str,
    authority: Option<&str>,
    uid: Option<&str>,
    adopt_from: Option<&str>,
) -> RetainedPvc {
    let mut labels = BTreeMap::from([(INSTANCE_LABEL.to_string(), instance.to_string())]);
    if let Some(authority) = authority {
        labels.insert(AUTHORITY_LABEL.to_string(), authority.to_string());
    }
    if let Some(uid) = uid {
        labels.insert(RUNTIME_UID_LABEL.to_string(), uid.to_string());
    }
    let mut annotations = BTreeMap::new();
    if let Some(adopt_from) = adopt_from {
        annotations.insert(
            ADOPT_FROM_UID_ANNOTATION.to_string(),
            adopt_from.to_string(),
        );
    }
    RetainedPvc {
        name: name.to_string(),
        labels,
        annotations,
    }
}

/// The `Lumen` of this reconcile: instance `search` in `namespace`, with the
/// new runtime uid `uid-new`.
fn lumen_in(namespace: &str) -> Lumen {
    let mut lumen = hpa_test_lumen("search", namespace, 1, 1);
    lumen.metadata.uid = Some("uid-new".to_string());
    lumen
}

fn restamp_to_new_uid() -> BTreeMap<String, String> {
    BTreeMap::from([(RUNTIME_UID_LABEL.to_string(), "uid-new".to_string())])
}

#[tokio::test]
async fn old_uid_without_annotation_refuses_and_names_the_annotation_key() {
    let control = FakeRetainedDataControl::seeded(vec![
        (
            "acme",
            pvc(
                "search-data-0",
                "search",
                Some(MANAGER),
                Some("uid-old"),
                None,
            ),
        ),
        (
            "acme",
            pvc(
                "search-data-1",
                "search",
                Some(MANAGER),
                Some("uid-old"),
                None,
            ),
        ),
    ]);
    let lumen = lumen_in("acme");

    let verdict = apply_retained_data_takeover(&control, &lumen)
        .await
        .expect("an old uid without the annotation refuses the apply");
    assert_eq!(verdict.reason, "UidMismatch");
    assert!(
        verdict.message.contains(ADOPT_FROM_UID_ANNOTATION),
        "the condition must name the annotation key: {}",
        verdict.message
    );
    assert!(control.adopted.lock().unwrap().is_empty());

    // The verdict reaches the status through the reconcile context.
    let context = json!({
        RETAINED_DATA_CONTEXT_KEY: verdict.message,
        RETAINED_DATA_REASON_CONTEXT_KEY: verdict.reason,
    });
    let facts = lumen.conditions(&ready_facts("search", 0), &context);
    let retained = condition(&facts, "RetainedDataAdoptable");
    assert_eq!(retained.status, ConditionStatus::False, "got: {facts:?}");
    assert_eq!(retained.reason, "UidMismatch");
    assert!(retained.message.contains(ADOPT_FROM_UID_ANNOTATION));
}

/// Negative control for the first acceptance criterion: the check is the only
/// thing that empties the plan. The same PVCs give a refusal (plan empty); a
/// namespace with no PVC gives none (the StatefulSet is applied as today).
#[tokio::test]
async fn the_refusal_is_the_only_thing_that_empties_the_plan() {
    let refused = FakeRetainedDataControl::seeded(vec![(
        "acme",
        pvc(
            "search-data-0",
            "search",
            Some(MANAGER),
            Some("uid-old"),
            None,
        ),
    )]);
    assert!(
        apply_retained_data_takeover(&refused, &lumen_in("acme"))
            .await
            .is_some(),
        "with the PVCs present the apply must be refused"
    );

    let fresh = FakeRetainedDataControl::default();
    assert!(
        apply_retained_data_takeover(&fresh, &lumen_in("acme"))
            .await
            .is_none(),
        "a fresh namespace must not block the apply"
    );
    assert_eq!(
        *fresh.list_calls.lock().unwrap(),
        vec![("acme".to_string(), "search".to_string())]
    );
}

#[tokio::test]
async fn matching_annotation_restamps_and_clears_the_condition() {
    let control = FakeRetainedDataControl::seeded(vec![(
        "acme",
        pvc(
            "search-data-0",
            "search",
            Some(MANAGER),
            Some("uid-old"),
            Some("uid-old"),
        ),
    )]);
    let lumen = lumen_in("acme");

    let verdict = apply_retained_data_takeover(&control, &lumen).await;
    assert!(
        verdict.is_none(),
        "an adoptable PVC does not refuse: {verdict:?}"
    );
    assert_eq!(
        *control.adopted.lock().unwrap(),
        vec![(
            "acme".to_string(),
            "search-data-0".to_string(),
            restamp_to_new_uid(),
        )]
    );

    // No refusal, so no condition: it is cleared.
    let facts = lumen.conditions(&ready_facts("search", 0), &json!({}));
    assert!(
        facts.iter().all(|c| c.type_ != "RetainedDataAdoptable"),
        "the condition must be absent once adopted: {facts:?}"
    );
}

#[tokio::test]
async fn foreign_instance_and_unlabelled_pvcs_are_never_patched() {
    // An unlabelled PVC of this instance refuses, and the adoptable one is
    // not patched either: the apply is refused as a whole.
    let control = FakeRetainedDataControl::seeded(vec![
        (
            "acme",
            pvc(
                "other-data-0",
                "other",
                Some(MANAGER),
                Some("uid-old"),
                Some("uid-old"),
            ),
        ),
        (
            "acme",
            pvc(
                "search-data-0",
                "search",
                None,
                Some("uid-old"),
                Some("uid-old"),
            ),
        ),
    ]);
    let verdict = apply_retained_data_takeover(&control, &lumen_in("acme"))
        .await
        .expect("the unlabelled PVC refuses the apply");
    assert_eq!(verdict.reason, "NotOperatorData");
    assert!(control.adopted.lock().unwrap().is_empty());
    assert!(
        !verdict.message.contains("other-data-0"),
        "a PVC of another instance is never considered: {}",
        verdict.message
    );

    // A PVC of another instance that would be adoptable is never listed, so
    // it is never patched.
    let foreign_only = FakeRetainedDataControl::seeded(vec![(
        "acme",
        pvc(
            "other-data-0",
            "other",
            Some(MANAGER),
            Some("uid-old"),
            Some("uid-old"),
        ),
    )]);
    assert!(
        apply_retained_data_takeover(&foreign_only, &lumen_in("acme"))
            .await
            .is_none()
    );
    assert!(foreign_only.adopted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn partial_set_refuses_the_whole_apply_and_patches_none() {
    let control = FakeRetainedDataControl::seeded(vec![
        (
            "acme",
            pvc(
                "search-data-0",
                "search",
                Some(MANAGER),
                Some("uid-old"),
                Some("uid-old"),
            ),
        ),
        (
            "acme",
            pvc("search-data-1", "search", Some(MANAGER), None, None),
        ),
        (
            "acme",
            pvc(
                "search-data-2",
                "search",
                Some(MANAGER),
                Some("uid-old"),
                Some("uid-old"),
            ),
        ),
    ]);

    let verdict = apply_retained_data_takeover(&control, &lumen_in("acme"))
        .await
        .expect("one claim without a uid label refuses the whole set");
    assert!(
        control.adopted.lock().unwrap().is_empty(),
        "no PVC of the three is patched"
    );
    assert!(
        verdict.message.contains("search-data-1"),
        "the refusal names the partial claim: {}",
        verdict.message
    );
}

#[tokio::test]
async fn only_the_lumens_namespace_and_listed_names_are_patched() {
    let control = FakeRetainedDataControl::seeded(vec![
        (
            "acme",
            pvc(
                "search-data-0",
                "search",
                Some(MANAGER),
                Some("uid-old"),
                Some("uid-old"),
            ),
        ),
        (
            "other",
            pvc(
                "search-data-0",
                "search",
                Some(MANAGER),
                Some("uid-old"),
                Some("uid-old"),
            ),
        ),
    ]);

    assert!(apply_retained_data_takeover(&control, &lumen_in("acme"))
        .await
        .is_none());

    let adopted = control.adopted.lock().unwrap().clone();
    assert_eq!(adopted.len(), 1, "only one PVC is patched: {adopted:?}");
    assert_eq!(adopted[0].0, "acme");
    assert!(
        adopted.iter().all(|(namespace, _, _)| namespace == "acme"),
        "no patch reaches another namespace: {adopted:?}"
    );
    assert_eq!(
        *control.list_calls.lock().unwrap(),
        vec![("acme".to_string(), "search".to_string())]
    );
}

#[tokio::test]
async fn absent_uid_skips_the_check() {
    let control = FakeRetainedDataControl::seeded(vec![(
        "acme",
        pvc(
            "search-data-0",
            "search",
            Some(MANAGER),
            Some("uid-old"),
            None,
        ),
    )]);
    let mut lumen = lumen_in("acme");
    lumen.metadata.uid = None;

    assert!(apply_retained_data_takeover(&control, &lumen)
        .await
        .is_none());
    assert!(
        control.list_calls.lock().unwrap().is_empty(),
        "no uid, no list"
    );
}

#[tokio::test]
async fn a_failed_list_fails_closed() {
    let control = FakeRetainedDataControl {
        list_fails: true,
        ..FakeRetainedDataControl::default()
    };

    let verdict = apply_retained_data_takeover(&control, &lumen_in("acme"))
        .await
        .expect("a list that cannot be read refuses the apply");
    assert_eq!(verdict.reason, "CheckFailed");
    assert!(control.adopted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn keep_does_nothing() {
    let control = FakeRetainedDataControl::seeded(vec![(
        "acme",
        pvc(
            "search-data-0",
            "search",
            Some(MANAGER),
            Some("uid-new"),
            None,
        ),
    )]);

    assert!(apply_retained_data_takeover(&control, &lumen_in("acme"))
        .await
        .is_none());
    assert!(control.adopted.lock().unwrap().is_empty());
}
