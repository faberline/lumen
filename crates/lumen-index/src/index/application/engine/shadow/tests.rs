use std::collections::BTreeMap;

use super::*;
use crate::index::application::engine::tests::{index_kw, item, kw_only_schema};
use crate::index::domain::field_index::FieldIndex;
use crate::index::domain::storage_error::StorageError;
use crate::persistence::infrastructure::rebuild_operation_store::{
    RebuildOperationStore, RebuildStoreError,
};
use crate::shared_kernel::types::document::{
    BatchUnindexDocsRequest, FieldValue, IndexRequest, ReplaceDocItem, ReplaceDocsRequest,
};
use crate::shared_kernel::types::schema::FieldSpec;

/// The normalized schema of the keyword-only test collection.
fn target_schema() -> BTreeMap<String, FieldSpec> {
    kw_only_schema()
        .fields
        .into_iter()
        .map(|(k, v)| (k, v.normalize()))
        .collect()
}

fn active_revision(e: &Engine, collection_id: &str) -> u64 {
    let state = e.state.read().unwrap();
    state.collections.get(collection_id).unwrap().data_version
}

fn email_fields(email: &str) -> BTreeMap<String, FieldValue> {
    let mut fields = BTreeMap::new();
    fields.insert("email".to_string(), FieldValue::String(email.to_string()));
    fields
}

#[test]
fn begin_shadow_opens_a_shadow_at_the_active_revision() {
    let e = Engine::new();
    e.create_collection("users", kw_only_schema()).unwrap();
    index_kw(&e, "users", "u1");
    let active = active_revision(&e, "users");

    e.begin_shadow("users", "op-1", target_schema()).unwrap();

    let shadows = e.shadows.lock().unwrap();
    let shadow = shadows.get("users").unwrap();
    assert_eq!(shadow.state.revision, active);
    assert_eq!(shadow.operation_id, "op-1");
    assert_eq!(shadow.target_schema, target_schema());
}

#[test]
fn second_begin_shadow_returns_the_typed_error() {
    let e = Engine::new();
    e.create_collection("users", kw_only_schema()).unwrap();
    e.begin_shadow("users", "op-1", target_schema()).unwrap();

    let err = e
        .begin_shadow("users", "op-2", target_schema())
        .unwrap_err();

    assert!(matches!(
        err.downcast_ref::<StorageError>(),
        Some(StorageError::ShadowAlreadyOpen(c)) if c == "users"
    ));
    let shadows = e.shadows.lock().unwrap();
    assert_eq!(shadows.get("users").unwrap().operation_id, "op-1");
}

#[test]
fn begin_shadow_on_unknown_collection_returns_the_typed_error() {
    let e = Engine::new();

    let err = e.begin_shadow("nope", "op-1", target_schema()).unwrap_err();

    assert!(matches!(
        err.downcast_ref::<StorageError>(),
        Some(StorageError::CollectionNotFound(c)) if c == "nope"
    ));
    assert!(e.shadows.lock().unwrap().is_empty());
}

#[test]
fn end_shadow_returns_true_once_then_false() {
    let e = Engine::new();
    e.create_collection("users", kw_only_schema()).unwrap();
    e.begin_shadow("users", "op-1", target_schema()).unwrap();

    assert!(e.end_shadow("users").unwrap());
    assert!(!e.end_shadow("users").unwrap());
    assert!(e.shadows.lock().unwrap().is_empty());
    assert!(!Engine::new().end_shadow("users").unwrap());
}

/// Runs the write calls of the comparison on `e` and returns each result as text.
/// Every call is made in the same order for both engines.
fn run_writes(e: &Engine) -> Vec<String> {
    let mut results = Vec::new();
    let indexed = e
        .index(
            "users",
            IndexRequest {
                items: vec![item("u4", "email", FieldValue::String("u4@x.com".into()))],
                request_id: None,
            },
        )
        .unwrap();
    results.push(format!("{indexed:?}"));
    e.delete("users", "u1", None).unwrap();
    results.push("delete: ok".to_string());
    e.unindex_docs(
        "users",
        BatchUnindexDocsRequest {
            external_ids: vec!["u2".to_string()],
        },
    )
    .unwrap();
    results.push("unindex_docs: ok".to_string());
    let replaced = e
        .replace_docs(
            "users",
            ReplaceDocsRequest {
                docs: vec![ReplaceDocItem {
                    external_id: "u3".to_string(),
                    version: None,
                    fields: email_fields("u3-new@x.com"),
                }],
            },
        )
        .unwrap();
    results.push(format!("{replaced:?}"));
    results
}

/// The `email` keyword that `eid` holds in `users`, if any.
fn email_at(e: &Engine, eid: &str) -> Option<String> {
    let state = e.state.read().unwrap();
    let coll = &state.collections["users"];
    let id = coll.interner.id(eid)?;
    match &coll.fields["email"] {
        FieldIndex::Keyword(k) => k.keyword_at(id),
        _ => unreachable!("email is a keyword field"),
    }
}

#[test]
fn writes_behave_the_same_with_and_without_a_shadow() {
    let plain = Engine::new();
    let shadowed = Engine::new();
    for e in [&plain, &shadowed] {
        e.create_collection("users", kw_only_schema()).unwrap();
        index_kw(e, "users", "u1");
        index_kw(e, "users", "u2");
        index_kw(e, "users", "u3");
    }
    shadowed
        .begin_shadow("users", "op-1", target_schema())
        .unwrap();

    // The shadow is open for every write of `shadowed`, `index` included.
    let plain_results = run_writes(&plain);
    let shadowed_results = run_writes(&shadowed);

    assert_eq!(
        plain_results, shadowed_results,
        "each write returns the same result with an open shadow"
    );
    for eid in ["u1", "u2", "u3", "u4"] {
        assert_eq!(
            email_at(&plain, eid),
            email_at(&shadowed, eid),
            "stored email of {eid} is the same with an open shadow"
        );
    }
    assert_eq!(
        active_revision(&plain, "users"),
        active_revision(&shadowed, "users"),
        "an open shadow must not change the write path's revision"
    );
    assert_eq!(
        shadowed.shadows.lock().unwrap()["users"].state.revision,
        active_revision(&shadowed, "users"),
        "the shadow revision follows the active revision"
    );
}

/// Active schema: `email` and a second keyword field `note`.
fn two_field_schema() -> crate::shared_kernel::types::schema::CreateCollectionRequest {
    let mut req = kw_only_schema();
    req.fields.insert("note".into(), email_spec());
    req
}

/// The keyword spec of the `email` field of the test collection, normalized.
fn email_spec() -> FieldSpec {
    kw_only_schema().fields["email"].clone().normalize()
}

/// Shadow target: `email` only, so a `note` write is refused by the shadow.
fn email_only() -> BTreeMap<String, FieldSpec> {
    target_schema()
}

fn shadow_revision(e: &Engine, collection_id: &str) -> u64 {
    e.shadows.lock().unwrap()[collection_id].state.revision
}

fn rejected_generation(err: &anyhow::Error) -> &'static str {
    match err.downcast_ref::<StorageError>() {
        Some(StorageError::DualWriteRejected { generation, .. }) => generation,
        other => panic!("expected DualWriteRejected, got {other:?}"),
    }
}

fn index_field(
    e: &Engine,
    eid: &str,
    field: &str,
    value: &str,
) -> anyhow::Result<crate::shared_kernel::types::document::IndexResponse> {
    e.index(
        "users",
        IndexRequest {
            items: vec![item(eid, field, FieldValue::String(value.into()))],
            request_id: None,
        },
    )
}

/// A store in `dir` wired into a new engine, with `users` created.
fn engine_with_store(
    dir: &std::path::Path,
    schema: crate::shared_kernel::types::schema::CreateCollectionRequest,
) -> Engine {
    let e = Engine::new();
    e.create_collection("users", schema).unwrap();
    e.set_rebuild_store(RebuildOperationStore::new(dir));
    e
}

#[test]
fn resume_restores_the_shadow_revision_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let before;
    {
        let a = engine_with_store(dir.path(), kw_only_schema());
        a.begin_shadow("users", "op-1", target_schema()).unwrap();
        index_kw(&a, "users", "u1");
        before = shadow_revision(&a, "users");
    }
    let b = engine_with_store(dir.path(), kw_only_schema());
    index_kw(&b, "users", "u1");

    assert!(b.resume_shadow("users").unwrap());

    let shadows = b.shadows.lock().unwrap();
    let shadow = &shadows["users"];
    assert_eq!(shadow.state.revision, before);
    assert_eq!(shadow.state.revision, active_revision(&b, "users"));
    assert_eq!(shadow.operation_id, "op-1");
    assert_eq!(shadow.target_schema, target_schema());
}

#[test]
fn a_refused_write_is_refused_by_the_same_generation_after_resume() {
    let dir = tempfile::tempdir().unwrap();
    {
        let a = engine_with_store(dir.path(), two_field_schema());
        a.begin_shadow("users", "op-1", email_only()).unwrap();
        let shadow_before = index_field(&a, "u1", "note", "x").unwrap_err();
        assert_eq!(rejected_generation(&shadow_before), "shadow");
        let active_before = index_field(&a, "u2", "ghost", "x").unwrap_err();
        assert_eq!(rejected_generation(&active_before), "active");
    }
    let b = engine_with_store(dir.path(), two_field_schema());
    assert!(b.resume_shadow("users").unwrap());

    let shadow_refused = index_field(&b, "u1", "note", "x").unwrap_err();
    assert_eq!(rejected_generation(&shadow_refused), "shadow");
    let active_refused = index_field(&b, "u2", "ghost", "x").unwrap_err();
    assert_eq!(rejected_generation(&active_refused), "active");
}

#[test]
fn an_unpersisted_revision_would_resume_stale() {
    let dir = tempfile::tempdir().unwrap();
    let revision_at_begin;
    let before;
    {
        let a = engine_with_store(dir.path(), kw_only_schema());
        a.begin_shadow("users", "op-1", target_schema()).unwrap();
        revision_at_begin = shadow_revision(&a, "users");
        index_kw(&a, "users", "u1");
        before = shadow_revision(&a, "users");
    }
    assert!(before > revision_at_begin);
    let on_disk = RebuildOperationStore::new(dir.path())
        .load("users")
        .unwrap()
        .unwrap();
    assert_eq!(on_disk.shadow_revision, Some(before));
}

#[test]
fn begin_shadow_with_a_store_records_the_schema_and_revision() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine_with_store(dir.path(), kw_only_schema());
    index_kw(&e, "users", "u1");
    let active = active_revision(&e, "users");

    e.begin_shadow("users", "op-1", target_schema()).unwrap();

    let on_disk = RebuildOperationStore::new(dir.path())
        .load("users")
        .unwrap()
        .unwrap();
    assert_eq!(on_disk.shadow_target_schema, Some(target_schema()));
    assert_eq!(on_disk.shadow_revision, Some(active));
}

#[test]
fn begin_shadow_with_a_competing_operation_is_refused_and_opens_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine_with_store(dir.path(), kw_only_schema());
    RebuildOperationStore::new(dir.path())
        .begin("users", "other-op")
        .unwrap();

    let err = e
        .begin_shadow("users", "op-1", target_schema())
        .unwrap_err();

    assert!(matches!(
        err.downcast_ref::<RebuildStoreError>(),
        Some(RebuildStoreError::Conflict { .. })
    ));
    assert!(!e.shadows.lock().unwrap().contains_key("users"));
}

#[test]
fn end_shadow_clears_the_record_so_resume_returns_false() {
    let dir = tempfile::tempdir().unwrap();
    {
        let a = engine_with_store(dir.path(), kw_only_schema());
        a.begin_shadow("users", "op-1", target_schema()).unwrap();
        assert!(a.end_shadow("users").unwrap());
    }
    let b = engine_with_store(dir.path(), kw_only_schema());

    assert!(!b.resume_shadow("users").unwrap());
}

#[test]
fn resume_shadow_returns_false_with_no_store_or_no_record() {
    assert!(!Engine::new().resume_shadow("users").unwrap());

    let dir = tempfile::tempdir().unwrap();
    let e = engine_with_store(dir.path(), kw_only_schema());
    assert!(!e.resume_shadow("users").unwrap());
}
