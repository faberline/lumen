//! The serving StatefulSet, layered on the shared workload primitive.

use serde_json::{json, Value};
use service_k8s::render::stateful_instance::StatefulInstanceError;
use service_k8s::render::{self, RenderCtx, ServiceStatefulSet, WorkloadVolumeClaim};

use std::collections::BTreeMap;

use crate::application::member_rollout::RolloutPartitions;
use crate::application::render::restart_hash::restart_required_hash;
use crate::application::render::serving_config::serving_env;
use crate::application::render::{
    serving_service_account_name, CLIENT_PORT, COMPONENT, EMBEDDED_DATA_DIR, HEADLESS_ENV_KEY,
    PEER_TLS_KEYS, PEER_TLS_MOUNT_PATH, PEER_TLS_VOLUME, RAFT_PORT, SERVING_TLS_KEYS,
    SERVING_TLS_MOUNT_PATH, SERVING_TLS_VOLUME,
};
use crate::domain::lumen_spec::Lumen;

/// The serving fleet: the shared workload primitive provides the StatefulSet's
/// identity, headless binding, downward-API pod identity, and common pod
/// template shell; Lumen layers its own ConfigMap-driven env, auth-secret
/// mount, PVC, probes, and observability annotations on top. At
/// `replicasPerShard <= 1` (single shard) the single-member path strips the
/// raft-only env vars and resets the apply-time replica count to exactly 1
/// (#1317) — more than one pod would be an uncoordinated shard-0 copy with no
/// consensus link.
pub(super) fn serving_statefulset(
    lumen: &Lumen,
    cx: &RenderCtx<'_>,
    headless: &str,
    profile: Option<&crate::domain::capacity::preflight::ResolvedProfile>,
) -> Result<Value, StatefulInstanceError> {
    let s = &lumen.spec.serving;
    let sa_name = serving_service_account_name(lumen);
    let res = render::requested_resources(&s.cpu, &s.memory);
    let mut volume_mounts = vec![json!({ "name": "tmp", "mountPath": "/tmp" })];
    let mut volumes = vec![json!({ "name": "tmp", "emptyDir": {} })];
    // #2890 R2: the instance's Raft identity, projected read-only. `items`
    // rather than a whole-Secret mount so the three keys the peer transport
    // loads are the three keys that reach the pod — an extra key added to the
    // Secret later cannot silently become part of what the container sees.
    if let Some(secret) = lumen.spec.peer_tls_secret.as_deref() {
        volumes.push(json!({
            "name": PEER_TLS_VOLUME,
            "secret": {
                "secretName": secret,
                "items": PEER_TLS_KEYS
                    .iter()
                    .map(|key| json!({ "key": key, "path": key }))
                    .collect::<Vec<_>>(),
            },
        }));
        volume_mounts.push(json!({
            "name": PEER_TLS_VOLUME,
            "mountPath": PEER_TLS_MOUNT_PATH,
            "readOnly": true,
        }));
    }
    // #3113 R2: the serving leaf, projected the same way and to its own path.
    // Kubernetes refreshes a projected Secret in place, so a renewed leaf
    // reaches the container without a new pod — which is what makes R9's
    // "no Pod rollout" a property of the projection rather than of the
    // controller's restraint.
    if let Some(secret) = lumen.spec.serving_tls_secret.as_deref() {
        volumes.push(json!({
            "name": SERVING_TLS_VOLUME,
            "secret": {
                "secretName": secret,
                "items": SERVING_TLS_KEYS
                    .iter()
                    .map(|key| json!({ "key": key, "path": key }))
                    .collect::<Vec<_>>(),
            },
        }));
        volume_mounts.push(json!({
            "name": SERVING_TLS_VOLUME,
            "mountPath": SERVING_TLS_MOUNT_PATH,
            "readOnly": true,
        }));
    }
    // Probes follow the port. A kubelet that spoke cleartext to a TLS listener
    // would read every failed handshake as an unhealthy pod and restart a
    // container that was serving correctly (#3113 R2/AC2).
    let probe_scheme = if lumen.spec.serving_tls_secret.is_some() {
        "HTTPS"
    } else {
        "HTTP"
    };
    let zone_when_unsatisfiable =
        if !lumen.spec.placement.zones.is_empty() && lumen.spec.replicas_per_shard > 1 {
            "DoNotSchedule"
        } else {
            "ScheduleAnyway"
        };
    let spread = |key: &str, when_unsatisfiable: &str| {
        json!({
            "maxSkew": 1,
            "topologyKey": key,
            "whenUnsatisfiable": when_unsatisfiable,
            "labelSelector": { "matchLabels": cx.selector(COMPONENT) },
        })
    };
    let image_pull_policy = lumen
        .spec
        .image_pull_policy
        .as_deref()
        .unwrap_or("IfNotPresent");
    let pvc_labels = crate::application::render::identity::data_artifact_labels(lumen, COMPONENT);
    let mut pvc_template = json!({
        "metadata": {
            "labels": pvc_labels,
        },
        "spec": {
            "accessModes": ["ReadWriteOnce"],
            "resources": { "requests": { "storage": s.raft_storage.clone() } },
        },
    });
    if let Some(sc) = &s.raft_storage_class {
        pvc_template["spec"]["storageClassName"] = json!(sc);
    }
    // Embedded mode keeps its index and AOF below the same PVC as the Raft
    // state. The shared renderer validates this as one exact direct child of
    // the `raft` parent mount and orders the pair parent-first. Replicated
    // shards use the Raft backend directly and must not receive this overlay.
    if lumen.spec.replicas_per_shard <= 1 {
        volume_mounts.push(json!({
            "name": "raft",
            "mountPath": EMBEDDED_DATA_DIR,
            "subPath": "data",
            "readOnly": false,
        }));
    }
    let serving_plan = ServiceStatefulSet {
        cx,
        name: cx.name(),
        component: COMPONENT,
        image: lumen.spec.image.as_str(),
        image_pull_policy,
        command: vec!["lumen".into(), "serve".into()],
        args: lumen.spec.extra_args.clone(),
        ports: vec![
            json!({ "name": "http", "containerPort": CLIENT_PORT, "protocol": "TCP" }),
            json!({ "name": "raft", "containerPort": RAFT_PORT, "protocol": "TCP" }),
        ],
        headless_service: headless,
        shard_count: lumen.spec.shard_count,
        replicas_per_shard: lumen.spec.replicas_per_shard,
        voter_count: lumen.spec.voter_count,
        headless_env_key: HEADLESS_ENV_KEY,
        // External SA name wins when configured (#2497); default to the
        // operator-owned per-instance SA when unset. Resolved through the same
        // helper the auth-delegator binding uses, so the identity the pods run
        // as and the identity that is granted delegated review cannot diverge.
        service_account_name: Some(&sa_name),
        env: serving_env(lumen),
        env_from: vec![],
        resources: res,
        pod_annotations: Some(json!({
            "prometheus.io/scrape": "true",
            "prometheus.io/port": CLIENT_PORT.to_string(),
            "prometheus.io/path": "/metrics",
            "lumen.dev/restart-hash": restart_required_hash(lumen, &BTreeMap::new()),
        })),
        pod_security_context: Some(render::restricted_pod_security_context()),
        container_security_context: Some(render::restricted_container_security_context()),
        termination_grace_period_seconds: Some(s.grace_secs),
        readiness_probe: Some(json!({
            "httpGet": { "path": "/readyz", "port": "http", "scheme": probe_scheme },
            "initialDelaySeconds": 5, "periodSeconds": 10,
            "timeoutSeconds": 3, "failureThreshold": 60,
        })),
        liveness_probe: Some(json!({
            "httpGet": { "path": "/healthz", "port": "http", "scheme": probe_scheme },
            "initialDelaySeconds": 15, "periodSeconds": 30,
            "timeoutSeconds": 5, "failureThreshold": 3,
        })),
        startup_probe: Some(json!({
            "httpGet": { "path": "/healthz", "port": "http", "scheme": probe_scheme },
            "periodSeconds": 5, "timeoutSeconds": 3, "failureThreshold": 120,
        })),
        lifecycle: None,
        volumes,
        volume_mounts,
        affinity: {
            let mut aff =
                crate::domain::capacity::placement::cross_namespace_dedicated_data_node_affinity();
            if !lumen.spec.placement.zones.is_empty() {
                aff["nodeAffinity"] = zone_node_affinity(&lumen.spec.placement.zones);
            }
            Some(aff)
        },
        // `profile` supplies the operator-resolved capacity selector and toleration;
        // `spec.placement` layers additional user selectors/tolerations.
        // The cross-namespace anti-affinity above stays operator-owned so data members of any
        // instance or namespace are kept mutually exclusive per node.
        node_selector: {
            let mut sel = std::collections::BTreeMap::new();
            if let Some(profile) = profile {
                sel.insert(profile.selector_key.clone(), profile.selector_value.clone());
            }
            for (k, v) in &lumen.spec.placement.node_selector {
                sel.insert(k.clone(), v.clone());
            }
            (!sel.is_empty()).then(|| json!(sel))
        },
        tolerations: {
            let mut tols = Vec::new();
            if let Some(profile) = profile {
                tols.push(json!({
                    "key": profile.selector_key,
                    "operator": "Equal",
                    "value": profile.selector_value,
                    "effect": "NoSchedule",
                }));
            }
            for t in &lumen.spec.placement.tolerations {
                tols.push(json!(t));
            }
            tols
        },
        topology_spread_constraints: vec![
            spread("topology.kubernetes.io/zone", zone_when_unsatisfiable),
            spread("kubernetes.io/hostname", "ScheduleAnyway"),
        ],
        revision_history_limit: Some(5),
        update_strategy: Some(json!({ "type": "RollingUpdate" })),
        volume_claim: Some(WorkloadVolumeClaim {
            name: "raft".into(),
            template: pvc_template,
            mount_path: "/var/lib/lumen",
            read_only: false,
        }),
    };
    // Keep Kubernetes' legacy Service env injection from replacing the
    // ConfigMap-backed numeric `LUMEN_PORT` with a `tcp://...` value.
    let mut sts = render::service_statefulset_with_service_links(serving_plan, false)?;
    if !lumen.spec.image_pull_secrets.is_empty() {
        sts["spec"]["template"]["spec"]["imagePullSecrets"] = json!(lumen.spec.image_pull_secrets);
    }
    if lumen.spec.replicas_per_shard <= 1 {
        if let Some(spec) = sts["spec"].as_object_mut() {
            let replicas = if lumen.spec.shard_count > 1 {
                lumen.spec.shard_count as i32
            } else {
                // Single shard, single member, no raft consensus (#1317):
                // clamp to exactly 1 — see `LumenSpec::storage_pod_count`
                // for why more than one pod here means uncoordinated shard-0 copies.
                1
            };
            spec.insert("replicas".into(), json!(replicas));
        }
        if let Some(env) = sts["spec"]["template"]["spec"]["containers"][0]["env"].as_array_mut() {
            // `shard_count > 1` at `replicasPerShard <= 1` is the routed
            // serving topology (#1398): each pod still needs its own stable
            // headless DNS name to forward cross-shard requests one hop to
            // the owning pod (`lumen::routing::shard_host`), so
            // `HEADLESS_ENV_KEY` is only stripped alongside the raft peer
            // env when there is truly one physical shard and nothing to
            // route to.
            let strip_headless = lumen.spec.shard_count <= 1;
            env.retain(|value| {
                let Some(name) = value["name"].as_str() else {
                    return true;
                };
                if name == HEADLESS_ENV_KEY {
                    return !strip_headless;
                }
                !matches!(name, "REPLICAS_PER_SHARD" | "VOTER_COUNT")
            });
        }
    }
    Ok(sts)
}

/// The label that names a shard on its pods, selectors and PodDisruptionBudget.
const SHARD_LABEL: &str = "lumen.dev/shard";

/// The serving fleet as StatefulSets. A single shard keeps today's one object,
/// named like the instance. Otherwise each shard gets its own StatefulSet named
/// `<name>-s<k>`, with its own members, its own hard anti-affinity and its own
/// zone spread, so a shard's replicas never share a node with each other while
/// two shards may.
/// Required node affinity to the configured zones (`spec.placement.zones`).
fn zone_node_affinity(zones: &[String]) -> Value {
    json!({
        "requiredDuringSchedulingIgnoredDuringExecution": {
            "nodeSelectorTerms": [{
                "matchExpressions": [{
                    "key": "topology.kubernetes.io/zone",
                    "operator": "In",
                    "values": zones,
                }],
            }],
        },
    })
}

pub(super) fn serving_statefulsets(
    lumen: &Lumen,
    cx: &RenderCtx<'_>,
    headless: &str,
    profile: Option<&crate::domain::capacity::preflight::ResolvedProfile>,
    partitions: &RolloutPartitions,
) -> Result<Vec<Value>, StatefulInstanceError> {
    let base = serving_statefulset(lumen, cx, headless, profile)?;
    if lumen.spec.shard_count <= 1 {
        let mut single = base;
        apply_partition(&mut single, lumen, partitions);
        return Ok(vec![single]);
    }
    Ok((0..lumen.spec.shard_count)
        .map(|shard| {
            let mut sts = shard_statefulset(base.clone(), lumen, cx, shard);
            apply_partition(&mut sts, lumen, partitions);
            sts
        })
        .collect())
}

/// Sets the `RollingUpdate` partition of the StatefulSet whose name has an
/// entry. A runtime of one member never gets a partition, and a name with no
/// entry keeps the strategy it already has.
fn apply_partition(sts: &mut Value, lumen: &Lumen, partitions: &RolloutPartitions) {
    if lumen.spec.replicas_per_shard <= 1 {
        return;
    }
    let partition = sts["metadata"]["name"]
        .as_str()
        .and_then(|name| partitions.0.get(name))
        .copied();
    if let Some(partition) = partition {
        sts["spec"]["updateStrategy"] = json!({
            "type": "RollingUpdate",
            "rollingUpdate": { "partition": partition },
        });
    }
}

/// The selector of one shard: the immutable runtime selector plus the shard
/// label. Shared by the StatefulSet, its pods' anti-affinity and its PDB.
pub(super) fn shard_selector(cx: &RenderCtx<'_>, shard: &str) -> Value {
    let mut selector = cx.selector(COMPONENT);
    put_shard_label(&mut selector, shard);
    selector
}

fn put_shard_label(labels: &mut Value, shard: &str) {
    labels
        .as_object_mut()
        .expect("label map")
        .insert(SHARD_LABEL.to_string(), json!(shard));
}

/// Walks `path` into a rendered object. A missing key panics: a per-shard edit
/// that silently skipped a path would render the wrong shard.
fn field<'a>(object: &'a mut Value, path: &[&str]) -> &'a mut Value {
    path.iter().fold(object, |value, key| {
        value
            .get_mut(*key)
            .unwrap_or_else(|| panic!("shard StatefulSet has no `{key}` (path {path:?})"))
    })
}

/// One shard's StatefulSet, edited from the base single-shard object.
fn shard_statefulset(mut sts: Value, lumen: &Lumen, cx: &RenderCtx<'_>, shard: u32) -> Value {
    let index = shard.to_string();
    *field(&mut sts, &["metadata", "name"]) = json!(format!("{}-s{shard}", cx.name()));
    put_shard_label(field(&mut sts, &["metadata", "labels"]), &index);
    put_shard_label(
        field(&mut sts, &["spec", "selector", "matchLabels"]),
        &index,
    );
    put_shard_label(
        field(&mut sts, &["spec", "template", "metadata", "labels"]),
        &index,
    );
    // Only this shard's members: the replica count of the whole runtime is the
    // sum of the shards, not of this object.
    *field(&mut sts, &["spec", "replicas"]) = json!(lumen.spec.replicas_per_shard.max(1));

    // The pod learns its shard from its own label, so the serving code reads
    // one value without the operator passing it per object.
    sts["spec"]["template"]["spec"]["containers"][0]["env"]
        .as_array_mut()
        .expect("serving container env")
        .push(json!({
            "name": "LUMEN_SHARD_INDEX",
            "valueFrom": { "fieldRef": { "fieldPath": "metadata.labels['lumen.dev/shard']" } },
        }));

    // Same-shard members never share a node; other shards may.
    *field(&mut sts, &["spec", "template", "spec", "affinity"]) =
        crate::domain::capacity::placement::shard_data_node_affinity(cx.name(), shard);
    // The zone intent applies to every shard too, not only to the single StatefulSet.
    if !lumen.spec.placement.zones.is_empty() {
        field(&mut sts, &["spec", "template", "spec", "affinity"])["nodeAffinity"] =
            zone_node_affinity(&lumen.spec.placement.zones);
    }

    // A three-voter shard must not put two voters into one zone when a zone
    // can still take one. The runtime-wide spreads stay soft.
    if lumen.spec.replicas_per_shard >= 3 && lumen.spec.voter_count >= 3 {
        field(
            &mut sts,
            &["spec", "template", "spec", "topologySpreadConstraints"],
        )
        .as_array_mut()
        .expect("spread constraints")
        .push(json!({
            "maxSkew": 1,
            "topologyKey": "topology.kubernetes.io/zone",
            "whenUnsatisfiable": "DoNotSchedule",
            "labelSelector": { "matchLabels": shard_selector(cx, &index) },
        }));
    }
    sts
}
