use std::collections::BTreeMap;

use serde_json::json;

use crate::domain::lumen_spec::access::{AccessSpec, ServiceAccountSubject};
use crate::domain::lumen_spec::serving::{AuthMode, LogFormat, ServingSpec};
use crate::domain::lumen_spec::topology::{ReshardPolicy, ShardMapSpec};
use crate::domain::lumen_spec::{
    EnvEntry, KeyRef, LumenSpec, PlacementProvider, PlacementSpec, MAX_BODY_LIMIT_BYTES,
    MIN_BODY_LIMIT_BYTES,
};

fn test_spec() -> LumenSpec {
    LumenSpec {
        image: "lumen:latest".into(),
        image_pull_policy: None,
        image_pull_secrets: Vec::new(),
        placement: PlacementSpec::default(),
        shard_count: 1,
        shard_map: ShardMapSpec::default(),
        replicas_per_shard: 1,
        voter_count: 1,
        log_format: LogFormat::Pretty,
        log_level: None,
        auth: AuthMode::Off,
        serving: ServingSpec::default(),
        reshard_policy: ReshardPolicy::default(),
        observability: false,
        network_policy: false,
        admission: None,
        service_account_name: None,
        service_account_annotations: BTreeMap::new(),
        peer_tls_secret: None,
        serving_tls_secret: None,
        body_limit_bytes: None,
        access: None,
        runtime: None,
        extra_env: Vec::new(),
        extra_args: Vec::new(),
    }
}

#[test]
fn validate_accepts_valid_direct_gce_machine_type() {
    let mut spec = test_spec();
    assert!(spec.validate().is_ok());

    spec.placement.initial_machine_type = "n2-standard-4".into();
    assert!(spec.validate().is_ok());

    spec.placement.initial_machine_type = "c2-standard-8".into();
    assert!(spec.validate().is_ok());
}

#[test]
fn validate_rejects_service_tier_machine_types() {
    let mut spec = test_spec();
    for invalid in ["lumen-premium", "bronze", "small", "tier-1", "large"] {
        spec.placement.initial_machine_type = invalid.into();
        let err = spec.validate().expect_err("expected error");
        assert!(
            err.contains("initialMachineType"),
            "error message should name initialMachineType: {err}"
        );
    }
}

#[test]
fn validate_accepts_omitted_or_in_range_body_limit() {
    let mut spec = test_spec();
    assert!(spec.validate().is_ok());

    spec.body_limit_bytes = Some(MIN_BODY_LIMIT_BYTES);
    assert!(spec.validate().is_ok());

    spec.body_limit_bytes = Some(8 * 1024 * 1024);
    assert!(spec.validate().is_ok());

    spec.body_limit_bytes = Some(MAX_BODY_LIMIT_BYTES);
    assert!(spec.validate().is_ok());
}

#[test]
fn validate_rejects_out_of_range_body_limit() {
    let mut spec = test_spec();
    for invalid in [0, 512, MIN_BODY_LIMIT_BYTES - 1, MAX_BODY_LIMIT_BYTES + 1] {
        spec.body_limit_bytes = Some(invalid);
        let err = spec.validate().expect_err("expected error");
        assert!(
            err.contains("bodyLimitBytes"),
            "error message should name bodyLimitBytes: {err}"
        );
        assert!(
            err.contains(&MIN_BODY_LIMIT_BYTES.to_string()),
            "error message should name lower bound: {err}"
        );
        assert!(
            err.contains(&MAX_BODY_LIMIT_BYTES.to_string()),
            "error message should name upper bound: {err}"
        );
    }
}

fn subject(namespace: &str, name: &str) -> ServiceAccountSubject {
    ServiceAccountSubject {
        namespace: namespace.into(),
        name: name.into(),
    }
}

#[test]
fn validate_accepts_exact_service_account_subjects() {
    let mut spec = test_spec();
    spec.access = Some(AccessSpec {
        allowed_service_accounts: vec![subject("apps", "web"), subject("team-a.prod", "svc-1")],
    });
    assert!(spec.validate().is_ok());
}

#[test]
fn validate_rejects_wildcard_group_raw_username_and_incomplete_subjects() {
    let invalid = [
        ("*", "web"),
        ("apps", "*"),
        ("apps", ""),
        ("", "web"),
        ("system:serviceaccounts", "web"),
        ("apps", "system:serviceaccount:apps:web"),
        ("apps", "a/b"),
        ("Apps", "web"),
    ];
    for (namespace, name) in invalid {
        let mut spec = test_spec();
        spec.access = Some(AccessSpec {
            allowed_service_accounts: vec![subject(namespace, name)],
        });
        let err = spec.validate().expect_err("expected error");
        assert!(
            err.contains("allowedServiceAccounts"),
            "error message should name allowedServiceAccounts for ({namespace}, {name}): {err}"
        );
    }
}

#[test]
fn deserialization_rejects_incomplete_group_and_unknown_subject_fields() {
    for value in [
        json!({"allowedServiceAccounts": [{"namespace": "apps"}]}),
        json!({"allowedServiceAccounts": [{"name": "web"}]}),
        json!({"allowedServiceAccounts": [{"namespace": "a", "name": "b", "group": "g"}]}),
    ] {
        assert!(
            serde_json::from_value::<AccessSpec>(value.clone()).is_err(),
            "must reject {value}"
        );
    }
}

#[test]
fn explicit_empty_list_is_deny_all_and_round_trips() {
    let access: AccessSpec =
        serde_json::from_value(json!({"allowedServiceAccounts": []})).expect("parse");
    assert_eq!(
        access,
        AccessSpec {
            allowed_service_accounts: vec![]
        }
    );
    assert_eq!(
        serde_json::to_value(&access).expect("serialize"),
        json!({"allowedServiceAccounts": []})
    );

    let mut spec = test_spec();
    spec.access = Some(access.clone());
    let round: LumenSpec =
        serde_json::from_value(serde_json::to_value(&spec).expect("serialize spec"))
            .expect("parse spec");
    assert_eq!(round.access, Some(access));
}

#[test]
fn absent_access_deserializes_to_none() {
    let spec: LumenSpec =
        serde_json::from_value(json!({"image": "lumen:latest"})).expect("parse spec");
    assert_eq!(spec.access, None);
    assert!(serde_json::to_value(&spec)
        .expect("serialize spec")
        .get("access")
        .is_none());
}

/// Every `env = "..."` option of `lumen serve` has a classification, and every
/// classified name exists in the source. Negative control: removing one entry
/// from `SERVE_OPTION_INVENTORY` fails this test.
#[test]
fn serve_option_inventory_classifies_every_serve_option() {
    use crate::domain::lumen_spec::runtime::SERVE_OPTION_INVENTORY;
    let source = include_str!("../../../../lumen/src/bin/lumen/cli/serve.rs");
    let found: Vec<&str> = source
        .split("env = \"")
        .skip(1)
        .map(|rest| rest.split('"').next().expect("closing quote"))
        .collect();
    assert!(!found.is_empty(), "serve.rs names no env option");
    for name in &found {
        assert!(
            SERVE_OPTION_INVENTORY.iter().any(|(n, _)| n == name),
            "serve option {name} has no classification in SERVE_OPTION_INVENTORY"
        );
    }
    for (name, _) in SERVE_OPTION_INVENTORY {
        assert!(
            found.contains(name),
            "inventory names {name}, which serve.rs does not define"
        );
    }
    assert_eq!(found.len(), SERVE_OPTION_INVENTORY.len());
}

#[test]
fn every_typed_runtime_option_has_a_field() {
    use crate::domain::lumen_spec::runtime::RuntimeSettings;
    let settings = RuntimeSettings {
        snapshot_secs: Some(1),
        grace_secs: Some(2),
        otlp_endpoint: Some("http://collector:4317".into()),
        bootstrap_max_bytes_per_sec: Some(3),
    };
    let value = serde_json::to_value(&settings).expect("serialize runtime");
    let mut keys: Vec<&str> = value
        .as_object()
        .expect("object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "bootstrapMaxBytesPerSec",
            "graceSecs",
            "otlpEndpoint",
            "snapshotSecs"
        ]
    );
}

fn spec_with_env(entries: Vec<EnvEntry>) -> LumenSpec {
    let mut spec = test_spec();
    spec.extra_env = entries;
    spec
}

fn literal_entry(name: &str, value: &str) -> EnvEntry {
    EnvEntry {
        name: name.into(),
        value: Some(value.into()),
        ..Default::default()
    }
}

#[test]
fn validate_accepts_each_single_source_env_entry() {
    let secret = EnvEntry {
        name: "MY_SECRET".into(),
        secret_key_ref: Some(KeyRef {
            name: "s".into(),
            key: "k".into(),
        }),
        ..Default::default()
    };
    let config_map = EnvEntry {
        name: "MY_CM".into(),
        config_map_key_ref: Some(KeyRef {
            name: "c".into(),
            key: "k".into(),
        }),
        ..Default::default()
    };
    for entry in [literal_entry("MY_LITERAL", "x"), secret, config_map] {
        assert!(spec_with_env(vec![entry]).validate().is_ok());
    }
}

#[test]
fn validate_rejects_env_entry_with_zero_or_two_sources() {
    let none = EnvEntry {
        name: "MY_NONE".into(),
        ..Default::default()
    };
    let two = EnvEntry {
        name: "MY_TWO".into(),
        value: Some("x".into()),
        secret_key_ref: Some(KeyRef {
            name: "s".into(),
            key: "k".into(),
        }),
        ..Default::default()
    };
    for entry in [none, two] {
        let err = spec_with_env(vec![entry])
            .validate()
            .expect_err("must reject");
        assert!(err.contains("extraEnv[0]"), "{err}");
        assert!(err.contains("exactly one"), "{err}");
    }
}

#[test]
fn validate_rejects_reserved_env_names() {
    for name in [
        "LUMEN_AUTH",
        "LUMEN_PORT",
        "POD_NAME",
        "RAFT_ID",
        "SHARD_COUNT",
        "VIRTUAL_BUCKET_COUNT",
        "VOTER_COUNT",
        "REPLICAS_PER_SHARD",
    ] {
        let err = spec_with_env(vec![literal_entry(name, "x")])
            .validate()
            .expect_err(name);
        assert!(err.contains(name), "{err}");
        assert!(err.contains("operator owns"), "{err}");
    }
    assert!(spec_with_env(vec![literal_entry("MY_SETTING", "x")])
        .validate()
        .is_ok());
}

#[test]
fn validate_rejects_duplicate_env_names() {
    let err = spec_with_env(vec![literal_entry("MY_A", "1"), literal_entry("MY_A", "2")])
        .validate()
        .expect_err("duplicate names");
    assert!(err.contains("duplicate name (MY_A)"), "{err}");
}

#[test]
fn validate_rejects_bad_env_names() {
    for name in ["1BAD", "has space", ""] {
        let err = spec_with_env(vec![literal_entry(name, "x")])
            .validate()
            .expect_err(name);
        assert!(
            err.contains("is not a valid environment variable name"),
            "{err}"
        );
    }
}

#[test]
fn validate_rejects_non_flag_args() {
    for arg in ["foo", "-x", "--has space"] {
        let mut spec = test_spec();
        spec.extra_args = vec![arg.into()];
        assert!(spec.validate().is_err(), "{arg} must be rejected");
    }
    for arg in ["--ok", "--ok=1"] {
        let mut spec = test_spec();
        spec.extra_args = vec![arg.into()];
        assert!(spec.validate().is_ok(), "{arg} must be accepted");
    }
}

#[test]
fn validate_error_never_contains_the_value() {
    let entry = literal_entry("1BAD", "SENTINEL-LITERAL-7731");
    let err = spec_with_env(vec![entry])
        .validate()
        .expect_err("invalid name");
    assert!(!err.contains("SENTINEL-LITERAL-7731"), "{err}");
}

// Reserved flags and the typed-versus-patch overlap (issue #40).

#[test]
fn reserved_flag_table_covers_every_reserved_option() {
    use crate::domain::lumen_spec::runtime::{
        OptionClass, RESERVED_SERVE_FLAGS, SERVE_OPTION_INVENTORY,
    };
    let table: std::collections::BTreeSet<&str> =
        RESERVED_SERVE_FLAGS.iter().map(|(_, env)| *env).collect();
    let inventory: std::collections::BTreeSet<&str> = SERVE_OPTION_INVENTORY
        .iter()
        .filter(|(_, class)| matches!(class, OptionClass::Reserved))
        .map(|(env, _)| *env)
        .collect();
    assert_eq!(table, inventory);
}

#[test]
fn validate_rejects_every_reserved_flag() {
    use crate::domain::lumen_spec::runtime::RESERVED_SERVE_FLAGS;
    for (flag, _) in RESERVED_SERVE_FLAGS {
        for arg in [flag.to_string(), format!("{flag}=SENTINEL-FLAG-4410")] {
            let mut spec = test_spec();
            spec.extra_args = vec![arg.clone()];
            let err = spec.validate().expect_err(&arg);
            assert!(err.contains(flag), "{err}");
            assert!(err.contains("flag the operator owns"), "{err}");
            assert!(!err.contains("SENTINEL-FLAG-4410"), "{err}");
        }
    }
}

#[test]
fn validate_rejects_every_reserved_env_name_in_the_inventory() {
    use crate::domain::lumen_spec::runtime::{OptionClass, SERVE_OPTION_INVENTORY};
    for (env, class) in SERVE_OPTION_INVENTORY {
        if !matches!(class, OptionClass::Reserved) {
            continue;
        }
        let spec = spec_with_env(vec![literal_entry(env, "SENTINEL-ENV-4411")]);
        let err = spec.validate().expect_err(env);
        assert!(err.contains(env), "{err}");
        assert!(err.contains("operator owns"), "{err}");
        assert!(!err.contains("SENTINEL-ENV-4411"), "{err}");
    }
}

#[test]
fn typed_runtime_options_table_matches_runtime_settings() {
    use crate::domain::lumen_spec::runtime::{
        OptionClass, RuntimeSettings, SERVE_OPTION_INVENTORY, TYPED_RUNTIME_OPTIONS,
    };
    let settings = RuntimeSettings {
        snapshot_secs: Some(60),
        grace_secs: Some(9),
        otlp_endpoint: Some("http://collector:4317".into()),
        bootstrap_max_bytes_per_sec: Some(1000),
    };
    let value = serde_json::to_value(&settings).unwrap();
    let mut keys: Vec<&str> = value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort();
    let mut table: Vec<&str> = TYPED_RUNTIME_OPTIONS
        .iter()
        .map(|(field, _, _)| *field)
        .collect();
    table.sort();
    assert_eq!(keys, table);
    for (_, env, _) in TYPED_RUNTIME_OPTIONS {
        assert!(
            SERVE_OPTION_INVENTORY
                .iter()
                .any(|(name, class)| name == env && matches!(class, OptionClass::Typed)),
            "{env} is not a typed option"
        );
    }
}

#[test]
fn non_reserved_flags_stay_accepted() {
    for arg in ["--snapshot-secs=5", "--ok"] {
        let mut spec = test_spec();
        spec.extra_args = vec![arg.to_string()];
        assert!(spec.validate().is_ok(), "{arg} must stay accepted");
    }
}

#[test]
fn validate_accepts_valid_zones() {
    let mut spec = test_spec();
    spec.placement.zones = vec!["us-central1-a".into()];
    assert!(spec.validate().is_ok());

    spec.replicas_per_shard = 3;
    spec.placement.zones = vec![
        "us-central1-a".into(),
        "us-central1-b".into(),
        "us-central1-c".into(),
    ];
    assert!(spec.validate().is_ok());
}

#[test]
fn validate_rejects_empty_or_blank_zone() {
    let mut spec = test_spec();
    for empty in ["", "  ", "\t"] {
        spec.placement.zones = vec![empty.into()];
        let err = spec.validate().expect_err("expected error");
        assert!(
            err.contains("placement.zones"),
            "error message should name placement.zones: {err}"
        );
    }
}

#[test]
fn validate_rejects_duplicate_zones() {
    let mut spec = test_spec();
    spec.placement.zones = vec!["us-central1-a".into(), "us-central1-a".into()];
    let err = spec.validate().expect_err("expected error");
    assert!(
        err.contains("placement.zones"),
        "error message should name placement.zones: {err}"
    );
}

#[test]
fn validate_rejects_insufficient_zones_for_multi_replica() {
    let mut spec = test_spec();
    spec.replicas_per_shard = 3;
    spec.placement.zones = vec!["us-central1-a".into(), "us-central1-b".into()];
    let err = spec.validate().expect_err("expected error");
    assert!(
        err.contains("placement.zones"),
        "error message should name placement.zones: {err}"
    );

    spec.replicas_per_shard = 2;
    spec.placement.zones = vec!["us-central1-a".into()];
    let err = spec.validate().expect_err("expected error");
    assert!(
        err.contains("placement.zones"),
        "error message should name placement.zones: {err}"
    );
}

#[test]
fn validate_rejects_machine_type_in_zones() {
    let mut spec = test_spec();
    spec.placement.zones = vec!["e2-standard-2".into()];
    let err = spec.validate().expect_err("expected error");
    assert!(
        err.contains("placement.zones"),
        "error message should name placement.zones: {err}"
    );
}

#[test]
fn placement_without_provider_is_catalog() {
    let bare: PlacementSpec = serde_json::from_value(json!({})).expect("parse");
    assert_eq!(bare.provider, PlacementProvider::Catalog);
    let with_selector: PlacementSpec =
        serde_json::from_value(json!({"nodeSelector": {"a": "b"}})).expect("parse");
    assert_eq!(with_selector.provider, PlacementProvider::Catalog);
}

#[test]
fn placement_provider_kubernetes_round_trips() {
    let parsed: PlacementSpec =
        serde_json::from_value(json!({"provider": "Kubernetes"})).expect("parse");
    assert_eq!(parsed.provider, PlacementProvider::Kubernetes);
    let value = serde_json::to_value(&parsed).expect("serialize");
    assert_eq!(value["provider"], json!("Kubernetes"));
    let default_value = serde_json::to_value(PlacementSpec::default()).expect("serialize");
    assert!(default_value.get("provider").is_none(), "{default_value}");
}

#[test]
fn placement_provider_unknown_value_is_refused() {
    let parsed = serde_json::from_value::<PlacementSpec>(json!({"provider": "Aws"}));
    assert!(parsed.is_err());
}

#[test]
fn kubernetes_provider_refuses_non_default_machine_type() {
    let mut spec = test_spec();
    spec.placement.provider = PlacementProvider::Kubernetes;
    spec.placement.initial_machine_type = "n2-standard-4".into();
    let err = spec.validate().expect_err("expected error");
    assert!(
        err.contains("placement.provider Kubernetes"),
        "error message should name placement.provider Kubernetes: {err}"
    );
    // Negative control: the same machine type is fine on the Catalog path.
    spec.placement.provider = PlacementProvider::Catalog;
    assert!(spec.validate().is_ok());
}

#[test]
fn kubernetes_provider_with_default_machine_type_is_valid() {
    let mut spec = test_spec();
    spec.placement.provider = PlacementProvider::Kubernetes;
    spec.placement.node_selector = BTreeMap::from([(
        "cloud.google.com/gke-nodepool".to_string(),
        "lumen-ssd".to_string(),
    )]);
    assert!(spec.validate().is_ok());
}
