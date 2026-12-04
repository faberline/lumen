//! Before a write is logged, a `NumberList` on a `vector` field becomes its
//! `Vector` (f32) form, so the WAL record is built from the stored value.

use crate::index::application::engine::Engine;
use crate::index::domain::collection::Collection;
use crate::index::domain::field_index::FieldIndex;
use crate::shared_kernel::log_entry::RaftLogEntry;
use crate::shared_kernel::types::document::FieldValue;

impl Engine {
    /// Turns each `NumberList` on a `vector` field of an `Index` or `ReplaceDocs`
    /// entry into its `Vector` form. Other fields, other entry kinds, an unknown
    /// collection and a poisoned state lock change nothing.
    pub(crate) fn vectors_before_log(&self, entry: &mut RaftLogEntry) {
        let Ok(state) = self.state.read() else {
            return;
        };
        match entry {
            RaftLogEntry::Index { collection_id, req } => {
                let Some(coll) = state.collections.get(collection_id.as_str()) else {
                    return;
                };
                for item in &mut req.items {
                    if is_vector_field(coll, &item.field) {
                        convert_number_list(&mut item.value);
                    }
                }
            }
            RaftLogEntry::ReplaceDocs { collection_id, req } => {
                let Some(coll) = state.collections.get(collection_id.as_str()) else {
                    return;
                };
                for doc in &mut req.docs {
                    for (name, value) in doc.fields.iter_mut() {
                        if is_vector_field(coll, name) {
                            convert_number_list(value);
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

fn is_vector_field(coll: &Collection, field: &str) -> bool {
    matches!(coll.fields.get(field), Some(FieldIndex::Vector { .. }))
}

fn convert_number_list(value: &mut FieldValue) {
    if matches!(value, FieldValue::NumberList(_)) {
        *value = value.vector_form().into_owned();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::index::application::engine::Engine;
    use crate::ingest::domain::wal_record::WalRecord;
    use crate::shared_kernel::log_entry::RaftLogEntry;
    use crate::shared_kernel::types::document::{
        FieldValue, IndexItem, IndexRequest, ReplaceDocItem, ReplaceDocsRequest,
    };
    use crate::shared_kernel::types::schema::{
        CreateCollectionRequest, FieldSpec, FieldType, VectorBackend, VectorMetric,
    };

    /// Collection `c`: a `vector` field `v` of dim 2 and a `keyword` field `k`.
    fn engine_with_vector_collection() -> Engine {
        let mut fields = BTreeMap::new();
        fields.insert(
            "v".to_string(),
            FieldSpec {
                field_type: FieldType::Vector,
                analyzer: None,
                multi: None,
                dim: Some(2),
                metric: Some(VectorMetric::Cosine),
                backend: Some(VectorBackend::FlatCpu),
                quantize: None,
                precision: None,
                scale: None,
                facetable: false,
            },
        );
        fields.insert(
            "k".to_string(),
            FieldSpec {
                field_type: FieldType::Keyword,
                analyzer: None,
                multi: None,
                dim: None,
                metric: None,
                backend: None,
                quantize: None,
                precision: None,
                scale: None,
                facetable: false,
            },
        );
        let e = Engine::new();
        e.create_collection("c", CreateCollectionRequest { fields })
            .unwrap();
        e
    }

    fn index_entry(collection: &str, field: &str, value: FieldValue) -> RaftLogEntry {
        RaftLogEntry::Index {
            collection_id: collection.to_string(),
            req: IndexRequest {
                request_id: None,
                items: vec![IndexItem {
                    external_id: "a".to_string(),
                    field: field.to_string(),
                    value,
                    version: None,
                }],
            },
        }
    }

    fn replace_entry(collection: &str, fields: BTreeMap<String, FieldValue>) -> RaftLogEntry {
        RaftLogEntry::ReplaceDocs {
            collection_id: collection.to_string(),
            req: ReplaceDocsRequest {
                docs: vec![ReplaceDocItem {
                    external_id: "a".to_string(),
                    version: None,
                    fields,
                }],
            },
        }
    }

    fn index_value(entry: &RaftLogEntry) -> &FieldValue {
        match entry {
            RaftLogEntry::Index { req, .. } => &req.items[0].value,
            _ => panic!("expected an Index entry"),
        }
    }

    #[test]
    fn vectors_before_log_turns_number_list_on_a_vector_field_into_vector() {
        let e = engine_with_vector_collection();
        let mut entry = index_entry("c", "v", FieldValue::NumberList(vec![0.1, 0.25]));

        e.vectors_before_log(&mut entry);

        match index_value(&entry) {
            FieldValue::Vector(v) => assert_eq!(v, &vec![0.1f64 as f32, 0.25f32]),
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    #[test]
    fn vectors_before_log_keeps_number_list_on_other_fields() {
        // Negative control: this fails if the function converts every NumberList.
        let e = engine_with_vector_collection();
        let mut entry = index_entry("c", "k", FieldValue::NumberList(vec![0.1, 0.25]));

        e.vectors_before_log(&mut entry);

        match index_value(&entry) {
            FieldValue::NumberList(list) => assert_eq!(list, &vec![0.1, 0.25]),
            other => panic!("expected NumberList, got {other:?}"),
        }
    }

    #[test]
    fn vectors_before_log_handles_replace_docs_and_unknown_collection() {
        let e = engine_with_vector_collection();
        let mut fields = BTreeMap::new();
        fields.insert("v".to_string(), FieldValue::NumberList(vec![0.5, 0.25]));
        fields.insert("k".to_string(), FieldValue::NumberList(vec![1.0]));
        let mut entry = replace_entry("c", fields.clone());

        e.vectors_before_log(&mut entry);

        match &entry {
            RaftLogEntry::ReplaceDocs { req, .. } => {
                let doc = &req.docs[0].fields;
                match &doc["v"] {
                    FieldValue::Vector(v) => assert_eq!(v, &vec![0.5f32, 0.25f32]),
                    other => panic!("expected Vector for v, got {other:?}"),
                }
                assert!(
                    matches!(&doc["k"], FieldValue::NumberList(l) if l == &vec![1.0]),
                    "k is not a vector field and must stay a NumberList"
                );
            }
            _ => panic!("expected a ReplaceDocs entry"),
        }

        // An unknown collection leaves the entry unchanged and does not panic.
        let mut missing = replace_entry("missing", fields.clone());
        let before = missing.clone();
        e.vectors_before_log(&mut missing);
        assert_eq!(
            WalRecord::new(missing).encode().unwrap(),
            WalRecord::new(before).encode().unwrap()
        );
    }

    #[test]
    fn vectors_before_log_keeps_the_vector_wire_bytes() {
        let e = engine_with_vector_collection();
        // The bytes a vector write has always written: the f32 vector record.
        let vector_bytes = WalRecord::new(index_entry(
            "c",
            "v",
            FieldValue::Vector(vec![0.5f32, 0.25]),
        ))
        .encode()
        .unwrap();

        // A number list on a vector field is turned into that vector before the
        // WAL record is built, so it writes the same bytes as the vector write.
        let mut entry = index_entry("c", "v", FieldValue::NumberList(vec![0.5, 0.25]));
        e.vectors_before_log(&mut entry);
        let after = WalRecord::new(entry.clone()).encode().unwrap();

        assert_eq!(
            vector_bytes, after,
            "a vector write must keep its old WAL bytes"
        );
        assert!(matches!(index_value(&entry), FieldValue::Vector(_)));
    }
}
