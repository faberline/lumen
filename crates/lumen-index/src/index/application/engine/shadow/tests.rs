use std::collections::BTreeMap;

use super::*;
use crate::index::application::engine::tests::{index_kw, kw_only_schema};
use crate::index::domain::storage_error::StorageError;
use crate::shared_kernel::types::document::{
    BatchUnindexDocsRequest, FieldValue, ReplaceDocItem, ReplaceDocsRequest,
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

    assert!(e.end_shadow("users"));
    assert!(!e.end_shadow("users"));
    assert!(e.shadows.lock().unwrap().is_empty());
    assert!(!Engine::new().end_shadow("users"));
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
    let shadow_revision = shadowed.shadows.lock().unwrap()["users"].state.revision;

    for e in [&plain, &shadowed] {
        e.delete("users", "u1", None).unwrap();
        e.unindex_docs(
            "users",
            BatchUnindexDocsRequest {
                external_ids: vec!["u2".to_string()],
            },
        )
        .unwrap();
        e.replace_docs(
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
    }

    assert_eq!(
        active_revision(&plain, "users"),
        active_revision(&shadowed, "users"),
        "an open shadow must not change the write path's revision"
    );
    assert_eq!(
        shadowed.shadows.lock().unwrap()["users"].state.revision,
        shadow_revision,
        "validation-only: no write moves the shadow's revision"
    );
}
