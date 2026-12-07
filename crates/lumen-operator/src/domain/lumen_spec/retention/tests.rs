use super::*;

use crate::application::render::{AUTHORITY_LABEL, MANAGER, RUNTIME_UID_LABEL};

const INSTANCE: &str = "search";
const OLD_UID: &str = "uid-old";
const NEW_UID: &str = "uid-new";

fn labels(instance: &str, authority: Option<&str>, uid: Option<&str>) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    map.insert(INSTANCE_LABEL.to_string(), instance.to_string());
    if let Some(authority) = authority {
        map.insert(AUTHORITY_LABEL.to_string(), authority.to_string());
    }
    if let Some(uid) = uid {
        map.insert(RUNTIME_UID_LABEL.to_string(), uid.to_string());
    }
    map
}

fn annotations(value: Option<&str>) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    if let Some(value) = value {
        map.insert(ADOPT_FROM_UID_ANNOTATION.to_string(), value.to_string());
    }
    map
}

fn is_refuse(decision: &TakeoverDecision) -> bool {
    matches!(decision, TakeoverDecision::Refuse { .. })
}

#[test]
fn rule1_foreign_instance_is_refused() {
    let l = labels("other", Some(MANAGER), Some(NEW_UID));
    let d = pvc_takeover(&l, &annotations(None), INSTANCE, NEW_UID);
    assert!(is_refuse(&d), "got {d:?}");
}

#[test]
fn rule1_missing_authority_label_is_refused() {
    let l = labels(INSTANCE, None, Some(NEW_UID));
    let d = pvc_takeover(&l, &annotations(None), INSTANCE, NEW_UID);
    assert!(is_refuse(&d), "got {d:?}");
}

#[test]
fn rule1_foreign_authority_is_refused() {
    let l = labels(INSTANCE, Some("someone-else"), Some(NEW_UID));
    let d = pvc_takeover(&l, &annotations(None), INSTANCE, NEW_UID);
    assert!(is_refuse(&d), "got {d:?}");
}

#[test]
fn rule2_same_uid_is_kept() {
    let l = labels(INSTANCE, Some(MANAGER), Some(NEW_UID));
    assert_eq!(
        pvc_takeover(&l, &annotations(None), INSTANCE, NEW_UID),
        TakeoverDecision::Keep
    );
    assert_eq!(
        pvc_takeover(&l, &annotations(Some(OLD_UID)), INSTANCE, NEW_UID),
        TakeoverDecision::Keep
    );
}

#[test]
fn rule3_missing_uid_label_is_refused() {
    let l = labels(INSTANCE, Some(MANAGER), None);
    let d = pvc_takeover(&l, &annotations(Some(OLD_UID)), INSTANCE, NEW_UID);
    assert!(is_refuse(&d), "got {d:?}");
}

#[test]
fn rule3_empty_uid_label_is_refused() {
    let l = labels(INSTANCE, Some(MANAGER), Some(""));
    let d = pvc_takeover(&l, &annotations(Some("")), INSTANCE, NEW_UID);
    assert!(is_refuse(&d), "got {d:?}");
}

#[test]
fn rule4_matching_annotation_adopts() {
    let l = labels(INSTANCE, Some(MANAGER), Some(OLD_UID));
    let d = pvc_takeover(&l, &annotations(Some(OLD_UID)), INSTANCE, NEW_UID);
    assert_eq!(
        d,
        TakeoverDecision::Adopt {
            restamp: BTreeMap::from([(RUNTIME_UID_LABEL.to_string(), NEW_UID.to_string())]),
        }
    );
}

#[test]
fn rule4_mismatching_annotation_is_refused() {
    let l = labels(INSTANCE, Some(MANAGER), Some(OLD_UID));
    let d = pvc_takeover(&l, &annotations(Some("uid-other")), INSTANCE, NEW_UID);
    assert!(is_refuse(&d), "got {d:?}");
}

#[test]
fn rule4_empty_annotation_is_refused() {
    let l = labels(INSTANCE, Some(MANAGER), Some(OLD_UID));
    let d = pvc_takeover(&l, &annotations(Some("")), INSTANCE, NEW_UID);
    assert!(is_refuse(&d), "got {d:?}");
}

#[test]
fn rule4_annotation_naming_the_new_uid_is_refused() {
    let l = labels(INSTANCE, Some(MANAGER), Some(OLD_UID));
    let d = pvc_takeover(&l, &annotations(Some(NEW_UID)), INSTANCE, NEW_UID);
    assert!(is_refuse(&d), "got {d:?}");
}

#[test]
fn name_reuse_without_annotation_is_refused() {
    // Negative control: same instance, different uid, no annotation.
    let l = labels(INSTANCE, Some(MANAGER), Some(OLD_UID));
    let d = pvc_takeover(&l, &annotations(None), INSTANCE, NEW_UID);
    assert!(is_refuse(&d), "got {d:?}");
    assert!(!matches!(d, TakeoverDecision::Adopt { .. }));
}

#[test]
fn partial_set_refuses_only_the_claim_without_uid() {
    let claims = [
        labels(INSTANCE, Some(MANAGER), Some(NEW_UID)),
        labels(INSTANCE, Some(MANAGER), None),
        labels(INSTANCE, Some(MANAGER), Some(NEW_UID)),
    ];
    let decisions: Vec<TakeoverDecision> = claims
        .iter()
        .map(|l| pvc_takeover(l, &annotations(Some(OLD_UID)), INSTANCE, NEW_UID))
        .collect();
    assert_eq!(decisions.len(), 3);
    assert_eq!(decisions[0], TakeoverDecision::Keep);
    assert!(is_refuse(&decisions[1]), "got {:?}", decisions[1]);
    assert_eq!(decisions[2], TakeoverDecision::Keep);
}

#[test]
fn refuse_reasons_leak_nothing() {
    const OLD: &str = "SENTINEL-UID-OLD-7f3a";
    const ANNOTATION: &str = "SENTINEL-ANNOTATION-9c1d";
    const NEW: &str = "SENTINEL-UID-NEW-2b8e";
    const INSTANCE_SENTINEL: &str = "SENTINEL-INSTANCE-4e6a";
    let secrets = [OLD, ANNOTATION, NEW, INSTANCE_SENTINEL];

    let mut reasons = Vec::new();

    // Rule 1: the instance argument is the sentinel, the PVC is another instance.
    let rule1 = labels("other", Some(MANAGER), Some(OLD));
    if let TakeoverDecision::Refuse { reason } = pvc_takeover(
        &rule1,
        &annotations(Some(ANNOTATION)),
        INSTANCE_SENTINEL,
        NEW,
    ) {
        reasons.push(reason);
    } else {
        panic!("rule 1 must refuse");
    }

    // Rule 3: no uid label, annotation holds the sentinel.
    let rule3 = labels(INSTANCE, Some(MANAGER), None);
    if let TakeoverDecision::Refuse { reason } =
        pvc_takeover(&rule3, &annotations(Some(ANNOTATION)), INSTANCE, NEW)
    {
        reasons.push(reason);
    } else {
        panic!("rule 3 must refuse");
    }

    // Rule 5: uid differs, annotation does not match.
    let rule5 = labels(INSTANCE, Some(MANAGER), Some(OLD));
    let d = pvc_takeover(&rule5, &annotations(Some(ANNOTATION)), INSTANCE, NEW);
    match &d {
        TakeoverDecision::Refuse { reason } => {
            assert!(
                reason.contains(ADOPT_FROM_UID_ANNOTATION),
                "rule 5 reason must name the annotation key: {reason}"
            );
            reasons.push(reason.clone());
        }
        other => panic!("rule 5 must refuse, got {other:?}"),
    }

    for reason in &reasons {
        for secret in secrets {
            assert!(!reason.contains(secret), "reason leaks {secret}: {reason}");
        }
    }
}
