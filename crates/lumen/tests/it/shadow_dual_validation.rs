//! A collection with an open shadow (#664): every write and delete is checked
//! against the Active and the Shadow schema before either one changes, and a
//! collection without a shadow keeps the old path.

use std::collections::BTreeMap;
use std::sync::Arc;

use lumen::storage::{Engine, StorageError};
use lumen::types::{
    BatchUnindexDocsRequest, CreateCollectionRequest, ExistsQuery, FieldSpec, FieldType,
    FieldValue, IndexItem, IndexRequest, QueryNode, ReplaceDocItem, ReplaceDocsRequest,
    SearchRequest,
};
use lumen_index::persistence::infrastructure::rebuild_operation_store::RebuildOperationStore;

fn spec(ft: FieldType) -> FieldSpec {
    FieldSpec {
        field_type: ft,
        analyzer: None,
        multi: None,
        dim: None,
        metric: None,
        backend: None,
        quantize: None,
        precision: None,
        scale: None,
        facetable: false,
    }
}

/// A keyword-only collection schema with the given fields.
fn schema(fields: &[&str]) -> CreateCollectionRequest {
    let mut f = BTreeMap::new();
    for name in fields {
        f.insert((*name).to_string(), spec(FieldType::Keyword));
    }
    CreateCollectionRequest { fields: f }
}

/// The shadow target: the same keyword fields, normalized, as a field map.
fn target(fields: &[&str]) -> BTreeMap<String, FieldSpec> {
    schema(fields)
        .fields
        .into_iter()
        .map(|(k, v)| (k, v.normalize()))
        .collect()
}

fn item(eid: &str, field: &str) -> IndexItem {
    IndexItem {
        external_id: eid.into(),
        field: field.into(),
        value: FieldValue::String(format!("{eid}@x.com")),
        version: None,
    }
}

fn index_items(e: &Engine, items: Vec<IndexItem>) -> anyhow::Result<()> {
    e.index(
        "users",
        IndexRequest {
            items,
            request_id: None,
        },
    )
    .map(|_| ())
}

/// The number of documents of `users` that have an `field` value.
fn total(e: &Engine, field: &str) -> u64 {
    e.search(
        "users",
        SearchRequest {
            query: Some(QueryNode::Exists(ExistsQuery {
                field: field.into(),
            })),
            limit: 100,
            offset: 0,
            cursor: None,
            routing_key: None,
            sort: None,
            track_total: lumen_shared_kernel::types::search::TrackTotal::Exact,
            collapse: None,
            scoring: None,
            filter: None,
        },
    )
    .unwrap()
    .total
}

#[test]
fn active_rejected_write_changes_nothing() {
    let e = Engine::new();
    e.create_collection("users", schema(&["email"])).unwrap();
    e.begin_shadow("users", "op-1", target(&["email", "extra"]))
        .unwrap();

    // `extra` is in the shadow target only: Active refuses it.
    let err = index_items(&e, vec![item("u1", "extra")]).unwrap_err();

    assert!(err.to_string().contains("active generation"), "{err}");
    assert!(matches!(
        err.downcast_ref::<StorageError>(),
        Some(StorageError::DualWriteRejected { .. })
    ));
    assert_eq!(total(&e, "email"), 0);

    index_items(&e, vec![item("u2", "email")]).unwrap();
    assert_eq!(total(&e, "email"), 1);
}

#[test]
fn shadow_rejected_write_changes_nothing() {
    let e = Engine::new();
    e.create_collection("users", schema(&["email", "note"]))
        .unwrap();
    e.begin_shadow("users", "op-1", target(&["email"])).unwrap();

    // The whole call is refused: the valid `email` item of it is not stored.
    let err = index_items(&e, vec![item("u1", "email"), item("u1", "note")]).unwrap_err();

    assert!(err.to_string().contains("shadow generation"), "{err}");
    assert_eq!(total(&e, "email"), 0);
}

#[test]
fn deletes_are_validated_before_either_generation_removes_the_document() {
    let e = Engine::new();
    e.create_collection("users", schema(&["email", "note"]))
        .unwrap();
    index_items(&e, vec![item("u1", "email")]).unwrap();
    e.begin_shadow("users", "op-1", target(&["email"])).unwrap();

    // `note` exists in Active but the shadow refuses it.
    assert!(e.delete("users", "u1", Some("note")).is_err());
    assert_eq!(total(&e, "email"), 1);

    e.unindex_docs(
        "users",
        BatchUnindexDocsRequest {
            external_ids: vec!["u1".to_string()],
        },
    )
    .unwrap();
    assert_eq!(total(&e, "email"), 0);
}

#[test]
fn concurrent_writes_with_a_shadow_all_land() {
    let e = Arc::new(Engine::new());
    e.create_collection("users", schema(&["email"])).unwrap();
    e.begin_shadow("users", "op-1", target(&["email"])).unwrap();

    std::thread::scope(|s| {
        for t in 0..4 {
            let e = Arc::clone(&e);
            s.spawn(move || {
                for n in 0..25 {
                    index_items(&e, vec![item(&format!("t{t}-{n}"), "email")]).unwrap();
                }
            });
        }
    });

    assert_eq!(total(&e, "email"), 100);
}

#[test]
fn collection_without_a_shadow_is_unchanged() {
    let e = Engine::new();
    e.create_collection("users", schema(&["email", "note"]))
        .unwrap();
    index_items(&e, vec![item("u1", "email"), item("u1", "note")]).unwrap();
    index_items(&e, vec![item("u2", "email")]).unwrap();
    assert_eq!(total(&e, "email"), 2);

    e.delete("users", "u2", None).unwrap();
    e.unindex_docs(
        "users",
        BatchUnindexDocsRequest {
            external_ids: vec!["u1".to_string()],
        },
    )
    .unwrap();
    assert_eq!(total(&e, "email"), 0);

    let mut fields = BTreeMap::new();
    fields.insert("email".to_string(), FieldValue::String("u3@x.com".into()));
    e.replace_docs(
        "users",
        ReplaceDocsRequest {
            docs: vec![ReplaceDocItem {
                external_id: "u3".to_string(),
                version: None,
                fields,
            }],
        },
    )
    .unwrap();
    assert_eq!(total(&e, "email"), 1);
}

/// The generation that refused a write, from its `DualWriteRejected` error.
fn refused_by(err: &anyhow::Error) -> &'static str {
    match err.downcast_ref::<StorageError>() {
        Some(StorageError::DualWriteRejected { generation, .. }) => generation,
        other => panic!("expected DualWriteRejected, got {other:?}"),
    }
}

/// A `users` collection with `email` and `note`, and the rebuild store in `dir`.
fn engine_with_store(dir: &std::path::Path) -> Engine {
    let e = Engine::new();
    e.create_collection("users", schema(&["email", "note"]))
        .unwrap();
    e.set_rebuild_store(RebuildOperationStore::new(dir));
    e
}

/// The shadow revision recorded on disk for `users`.
fn stored_shadow_revision(dir: &std::path::Path) -> Option<u64> {
    RebuildOperationStore::new(dir)
        .load("users")
        .unwrap()
        .unwrap()
        .shadow_revision
}

#[test]
fn restart_keeps_both_revisions() {
    let dir = tempfile::tempdir().unwrap();
    let before;
    {
        let a = engine_with_store(dir.path());
        a.begin_shadow("users", "op-1", target(&["email"])).unwrap();
        let at_begin = stored_shadow_revision(dir.path()).unwrap();

        index_items(&a, vec![item("u1", "email")]).unwrap();
        before = stored_shadow_revision(dir.path()).unwrap();
        assert!(
            before > at_begin,
            "accepted write must persist a newer revision"
        );

        // Refused before the restart: `note` by the shadow, `ghost` by Active.
        let shadow_refused = index_items(&a, vec![item("u2", "note")]).unwrap_err();
        assert_eq!(refused_by(&shadow_refused), "shadow");
        let active_refused = index_items(&a, vec![item("u3", "ghost")]).unwrap_err();
        assert_eq!(refused_by(&active_refused), "active");
        assert_eq!(stored_shadow_revision(dir.path()), Some(before));
        drop(a);
    }

    // Restart: a new engine over the same store, with the accepted write replayed.
    let b = engine_with_store(dir.path());
    index_items(&b, vec![item("u1", "email")]).unwrap();
    assert!(b.resume_shadow("users").unwrap());
    assert_eq!(stored_shadow_revision(dir.path()), Some(before));

    // The same two writes are refused by the same generations after the restart.
    let shadow_refused = index_items(&b, vec![item("u2", "note")]).unwrap_err();
    assert_eq!(refused_by(&shadow_refused), "shadow");
    let active_refused = index_items(&b, vec![item("u3", "ghost")]).unwrap_err();
    assert_eq!(refused_by(&active_refused), "active");

    // Active and Shadow still move together: one more accepted write moves both by one.
    index_items(&b, vec![item("u4", "email")]).unwrap();
    assert_eq!(stored_shadow_revision(dir.path()), Some(before + 1));
}
