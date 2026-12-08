//! Capability activation of a fleet (#503), checked through the public
//! operator surface: a mixed-version status must refuse activation, and it
//! must not change what the operator renders, so routing stays unchanged.

#![cfg(feature = "operator")]

use kube::api::ObjectMeta;
use lumen::operator::domain::lumen_spec::capability_activation::drive_activation_status;
use lumen::operator::domain::lumen_spec::member_versions::MemberVersionReport;
use lumen::operator::domain::lumen_spec::status::{LumenMemberStatus, LumenStatus};
use lumen::operator::render::render;
use lumen::operator::{Lumen, LumenSpec};
use serde_json::{json, Value};

const NOW: u64 = 1_000_000;
const CAP: &str = "search_facets_v1";

/// Build a `Lumen` from the YAML an operator would apply, as the retirement
/// oracle does, so the CRD's own deserializer runs.
fn lumen_from(spec_overrides: Value) -> Lumen {
    let mut spec = json!({
        "image": "lumen:test",
        "shardCount": 1,
        "replicasPerShard": 1,
        "voterCount": 1,
    });
    let base = spec.as_object_mut().unwrap();
    for (k, v) in spec_overrides.as_object().unwrap() {
        base.insert(k.clone(), v.clone());
    }
    let spec: LumenSpec =
        serde_json::from_value(spec).unwrap_or_else(|e| panic!("spec does not deserialize: {e}"));
    let mut l = Lumen::new("acct", spec);
    l.metadata = ObjectMeta {
        name: Some("acct".into()),
        namespace: Some("acme".into()),
        uid: Some("uid-1234".into()),
        generation: Some(1),
        ..Default::default()
    };
    l
}

fn names() -> Vec<String> {
    vec!["search-0".to_string(), "search-1".to_string()]
}

/// One member runs the new binary, the other the old one: a mixed fleet.
fn mixed_reports() -> Vec<MemberVersionReport> {
    vec![
        MemberVersionReport {
            name: "search-0".to_string(),
            version: "0.7.0".to_string(),
            capabilities: vec![CAP.to_string()],
            compatibility_version: "0.2".to_string(),
            observed_at_secs: NOW,
        },
        MemberVersionReport {
            name: "search-1".to_string(),
            version: "0.6.9".to_string(),
            capabilities: Vec::new(),
            compatibility_version: "0.1".to_string(),
            observed_at_secs: NOW,
        },
    ]
}

fn kinds(objs: &[Value]) -> Vec<String> {
    objs.iter()
        .map(|o| o["kind"].as_str().unwrap_or_default().to_string())
        .collect()
}

#[test]
fn mixed_version_status_does_not_change_the_rendered_objects() {
    let mut lumen = lumen_from(json!({}));
    let before = render(&lumen).expect("the Lumen renders without status");

    let activation = drive_activation_status(None, &names(), &mixed_reports(), NOW);
    assert!(activation.refusal.is_some(), "{activation:?}");
    lumen.status = Some(LumenStatus {
        members: vec![
            LumenMemberStatus {
                name: "search-0".into(),
                version: "0.7.0".into(),
                capabilities: vec![CAP.into()],
                compatibility_version: "0.2".into(),
                state: "Reported".into(),
            },
            LumenMemberStatus {
                name: "search-1".into(),
                version: "0.6.9".into(),
                capabilities: Vec::new(),
                compatibility_version: "0.1".into(),
                state: "Reported".into(),
            },
        ],
        capability_activation: Some(activation),
        ..Default::default()
    });

    let after = render(&lumen).expect("the Lumen renders with a mixed status");
    assert_eq!(after, before, "routing must not read the activation status");
    let names = kinds(&after);
    assert!(names.iter().any(|k| k == "StatefulSet"), "{names:?}");
    assert!(names.iter().any(|k| k == "Service"), "{names:?}");
}

#[test]
fn mixed_cluster_is_refused_through_the_public_operator_path() {
    let status = drive_activation_status(None, &names(), &mixed_reports(), NOW);
    assert!(status.active_capabilities.is_empty(), "{status:?}");
    assert!(status.refusal.is_some(), "{status:?}");
}
