use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;
use crate::index::application::engine::tests::{index_kw, item, kw_only_schema};
use crate::index::domain::storage_error::StorageError;
use crate::shared_kernel::log_entry::RaftLogEntry;
use crate::shared_kernel::types::document::{
    BatchUnindexDocsRequest, FieldValue, IndexRequest, ReplaceDocItem, ReplaceDocsRequest,
};
use crate::shared_kernel::types::schema::FieldSpec;

/// The keyword spec of the `email` field of the test collection, normalized.
fn email_spec() -> FieldSpec {
    kw_only_schema().fields["email"].clone().normalize()
}

/// Active schema: `email` only.
/// Shadow target: `email` only, so a `note` write is refused by the shadow.
fn email_only() -> BTreeMap<String, FieldSpec> {
    kw_only_schema()
        .fields
        .into_iter()
        .map(|(k, v)| (k, v.normalize()))
        .collect()
}

/// Active schema: `email` and a second keyword field `note`.
fn two_field_schema() -> crate::shared_kernel::types::schema::CreateCollectionRequest {
    let mut req = kw_only_schema();
    req.fields.insert("note".into(), email_spec());
    req
}

fn active_revision(e: &Engine, collection_id: &str) -> u64 {
    let state = e.state.read().unwrap();
    state.collections.get(collection_id).unwrap().data_version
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

fn stored(e: &Engine, eid: &str) -> bool {
    let state = e.state.read().unwrap();
    state.collections["users"].interner.id(eid).is_some()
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

#[test]
fn active_reject_changes_neither_generation() {
    let e = Engine::new();
    e.create_collection("users", kw_only_schema()).unwrap();
    let mut target = email_only();
    target.insert("extra".into(), email_spec());
    e.begin_shadow("users", "op-1", target).unwrap();
    let (a0, s0) = (active_revision(&e, "users"), shadow_revision(&e, "users"));

    // `extra` is in the shadow target but not in Active.
    let err = index_field(&e, "u9", "extra", "x").unwrap_err();

    assert_eq!(rejected_generation(&err), "active");
    assert_eq!(active_revision(&e, "users"), a0);
    assert_eq!(shadow_revision(&e, "users"), s0);
    assert_eq!(a0, s0);
    assert!(!stored(&e, "u9"));
}

#[test]
fn shadow_reject_changes_neither_generation() {
    let e = Engine::new();
    e.create_collection("users", two_field_schema()).unwrap();
    e.begin_shadow("users", "op-1", email_only()).unwrap();
    let (a0, s0) = (active_revision(&e, "users"), shadow_revision(&e, "users"));

    // `note` is in Active but not in the shadow target.
    let err = index_field(&e, "u9", "note", "x").unwrap_err();

    assert_eq!(rejected_generation(&err), "shadow");
    assert_eq!(active_revision(&e, "users"), a0);
    assert_eq!(shadow_revision(&e, "users"), s0);
    assert_eq!(a0, s0);
    assert!(!stored(&e, "u9"));
}

#[test]
fn both_reject_reports_active_first() {
    let e = Engine::new();
    e.create_collection("users", kw_only_schema()).unwrap();
    e.begin_shadow("users", "op-1", email_only()).unwrap();

    // `ghost` is in neither schema.
    let err = index_field(&e, "u9", "ghost", "x").unwrap_err();

    assert_eq!(rejected_generation(&err), "active");
}

#[test]
fn accepted_write_moves_both_revisions_together() {
    let e = Engine::new();
    e.create_collection("users", kw_only_schema()).unwrap();
    e.begin_shadow("users", "op-1", email_only()).unwrap();
    let a0 = active_revision(&e, "users");

    index_kw(&e, "users", "u1");

    let a1 = active_revision(&e, "users");
    assert!(a1 > a0);
    assert_eq!(shadow_revision(&e, "users"), a1);
}

#[test]
fn delete_is_checked_against_both_generations() {
    let e = Engine::new();
    e.create_collection("users", two_field_schema()).unwrap();
    index_kw(&e, "users", "u1");
    e.begin_shadow("users", "op-1", email_only()).unwrap();
    let (a0, s0) = (active_revision(&e, "users"), shadow_revision(&e, "users"));

    // `note` exists in Active, but the shadow refuses it: nothing is removed.
    let err = e.delete("users", "u1", Some("note")).unwrap_err();

    assert_eq!(rejected_generation(&err), "shadow");
    assert!(stored(&e, "u1"));
    assert_eq!(active_revision(&e, "users"), a0);
    assert_eq!(shadow_revision(&e, "users"), s0);
    assert_eq!(a0, s0);

    // `email` is valid in both generations.
    e.delete("users", "u1", Some("email")).unwrap();
    assert_eq!(active_revision(&e, "users"), shadow_revision(&e, "users"));
}

#[test]
fn unindex_docs_moves_both_revisions_together() {
    let e = Engine::new();
    e.create_collection("users", kw_only_schema()).unwrap();
    index_kw(&e, "users", "u1");
    e.begin_shadow("users", "op-1", email_only()).unwrap();

    e.unindex_docs(
        "users",
        BatchUnindexDocsRequest {
            external_ids: vec!["u1".to_string()],
        },
    )
    .unwrap();

    assert_eq!(active_revision(&e, "users"), shadow_revision(&e, "users"));
}

#[test]
fn replace_docs_with_a_shadow_rejected_field_changes_nothing() {
    let e = Engine::new();
    e.create_collection("users", two_field_schema()).unwrap();
    index_kw(&e, "users", "u3");
    e.begin_shadow("users", "op-1", email_only()).unwrap();
    let (a0, s0) = (active_revision(&e, "users"), shadow_revision(&e, "users"));

    let mut fields = BTreeMap::new();
    fields.insert("note".to_string(), FieldValue::String("x".into()));
    let err = e
        .replace_docs(
            "users",
            ReplaceDocsRequest {
                docs: vec![ReplaceDocItem {
                    external_id: "u3".to_string(),
                    version: None,
                    fields,
                }],
            },
        )
        .unwrap_err();

    assert_eq!(rejected_generation(&err), "shadow");
    assert_eq!(active_revision(&e, "users"), a0);
    assert_eq!(shadow_revision(&e, "users"), s0);
    assert_eq!(a0, s0);
}

#[test]
fn concurrent_writes_end_with_equal_revisions() {
    let e = Arc::new(Engine::new());
    e.create_collection("users", kw_only_schema()).unwrap();
    e.begin_shadow("users", "op-1", email_only()).unwrap();

    std::thread::scope(|s| {
        for t in 0..8 {
            let e = Arc::clone(&e);
            s.spawn(move || {
                for n in 0..25 {
                    index_kw(&e, "users", &format!("t{t}-{n}"));
                }
            });
        }
    });

    assert_eq!(active_revision(&e, "users"), shadow_revision(&e, "users"));
    let stored_count = (0..8)
        .flat_map(|t| (0..25).map(move |n| format!("t{t}-{n}")))
        .filter(|eid| stored(&e, eid))
        .count();
    assert_eq!(stored_count, 200);
}

/// Negative control: `apply_local_record_unchecked` is the apply without the
/// dual gate. Through it the shadow revision is left behind, so the gate is
/// what keeps the two revisions equal.
#[test]
fn bypassed_gate_leaves_the_shadow_behind() {
    let e = Engine::new();
    e.create_collection("users", kw_only_schema()).unwrap();
    e.begin_shadow("users", "op-1", email_only()).unwrap();

    e.apply_local_record_unchecked(RaftLogEntry::Index {
        collection_id: "users".into(),
        req: IndexRequest {
            items: vec![item("u1", "email", FieldValue::String("u1@x.com".into()))],
            request_id: None,
        },
    })
    .unwrap();

    assert_ne!(shadow_revision(&e, "users"), active_revision(&e, "users"));
}

#[test]
fn no_shadow_takes_the_old_path() {
    let e = Engine::new();
    e.create_collection("users", kw_only_schema()).unwrap();
    index_kw(&e, "users", "u1");
    assert!(e.shadows.lock().unwrap().is_empty());

    e.begin_shadow("users", "op-1", email_only()).unwrap();
    assert!(e.end_shadow("users").unwrap());
    index_kw(&e, "users", "u2");

    assert!(e.shadows.lock().unwrap().is_empty());
    assert!(stored(&e, "u2"));
}
