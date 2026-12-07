//! The dual-generation write gate of an open shadow (#664).
//!
//! While a shadow is open for a collection, each write and delete of that
//! collection is checked against the Active schema and against the shadow's
//! target schema. Only when both accept does the write apply to Active, and
//! both revisions move together. A reject from either side changes neither.
//! A collection with no open shadow takes the old path with no extra work.

use std::collections::{BTreeMap, HashMap};

use anyhow::{anyhow, Result};

use crate::index::application::engine::raft_dispatch::ApplyOutcome;
use crate::index::application::engine::Engine;
use crate::index::domain::collection::Collection;
use crate::index::domain::dual_validation::{
    decide_dual_write, DualDecision, Generation, GenerationState,
};
use crate::index::domain::field_index::FieldIndex;
use crate::index::domain::schema_validation::validate_value;
use crate::index::domain::storage_error::StorageError;
use crate::shared_kernel::log_entry::RaftLogEntry;
use crate::shared_kernel::types::document::FieldValue;
use crate::shared_kernel::types::schema::FieldSpec;

/// One field check of a write or a delete.
enum Probe<'a> {
    /// The field must exist in the schema and accept the value.
    Value {
        field: &'a str,
        value: &'a FieldValue,
    },
    /// The field must exist in the schema (a delete of one field).
    Name { field: &'a str },
}

impl Engine {
    /// The apply of one direct call, with the dual gate of an open shadow.
    pub(in crate::index::application) fn apply_with_shadow_gate(
        &self,
        entry: RaftLogEntry,
    ) -> Result<ApplyOutcome> {
        let Some(collection_id) = gated_collection(&entry).map(str::to_owned) else {
            return self.apply_local_record_unchecked(entry);
        };
        // Lock order: `shadows`, then `state`. The guard of `shadows` is held
        // from the check until the shadow revision is set, so concurrent writes
        // of a shadowed collection run one after another.
        let mut shadows = self
            .shadows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !shadows.contains_key(&collection_id) {
            drop(shadows);
            return self.apply_local_record_unchecked(entry);
        }
        let decision = {
            let state = self.state.read().map_err(|_| anyhow!("state poisoned"))?;
            let coll = match state.collections.get(collection_id.as_str()) {
                Some(coll) if coll.deleted_at.is_none() => coll,
                // The old path reports the missing or deleted collection itself.
                _ => {
                    drop(state);
                    drop(shadows);
                    return self.apply_local_record_unchecked(entry);
                }
            };
            let shadow = &shadows[&collection_id];
            let probes = probes(&entry);
            decide_dual_write(
                &GenerationState {
                    revision: coll.data_version,
                },
                &shadow.state,
                check_active(coll, &probes),
                check_shadow(&shadow.target_schema, &probes),
            )
        };
        match decision {
            DualDecision::Reject { generation, reason } => {
                let generation = match generation {
                    Generation::Active => "active",
                    Generation::Shadow => "shadow",
                };
                Err(StorageError::DualWriteRejected {
                    collection: collection_id,
                    generation,
                    reason,
                }
                .into())
            }
            DualDecision::Accept { .. } => {
                // The apply takes `state` itself, so it runs with no guard held.
                let outcome = self.apply_local_record_unchecked(entry);
                // Active moves its own revision during the apply (it can move
                // more than once, for example in `clear_search_cache`). The shadow
                // copies that value, so both stay equal even when the apply failed.
                let active_revision = {
                    let state = self.state.read().map_err(|_| anyhow!("state poisoned"))?;
                    state
                        .collections
                        .get(collection_id.as_str())
                        .map(|coll| coll.data_version)
                };
                let mut persisted = Ok(());
                if let (Some(revision), Some(shadow)) =
                    (active_revision, shadows.get_mut(&collection_id))
                {
                    shadow.state.revision = revision;
                    // #712: the new shadow revision is durable before the caller sees the write.
                    persisted = self.persist_shadow_revision(&collection_id, revision);
                }
                let outcome = outcome?;
                persisted?;
                Ok(outcome)
            }
        }
    }
}

/// The collection of a write or a delete that the gate checks. Other entries
/// (schema changes, collection drops) are not gated.
fn gated_collection(entry: &RaftLogEntry) -> Option<&str> {
    match entry {
        RaftLogEntry::Index { collection_id, .. }
        | RaftLogEntry::Delete { collection_id, .. }
        | RaftLogEntry::UnindexDocs { collection_id, .. }
        | RaftLogEntry::ReplaceDocs { collection_id, .. } => Some(collection_id.as_str()),
        _ => None,
    }
}

/// The checks that `entry` needs, in the order of the entry.
fn probes(entry: &RaftLogEntry) -> Vec<Probe<'_>> {
    match entry {
        RaftLogEntry::Index { req, .. } => req
            .items
            .iter()
            .map(|item| Probe::Value {
                field: item.field.as_str(),
                value: &item.value,
            })
            .collect(),
        RaftLogEntry::ReplaceDocs { req, .. } => req
            .docs
            .iter()
            .flat_map(|doc| {
                doc.fields.iter().map(|(field, value)| Probe::Value {
                    field: field.as_str(),
                    value,
                })
            })
            .collect(),
        RaftLogEntry::Delete {
            field: Some(field), ..
        } => vec![Probe::Name {
            field: field.as_str(),
        }],
        // A delete of a whole document, and an unindex of documents, check nothing.
        _ => Vec::new(),
    }
}

/// The check of `probes` against the Active schema.
fn check_active(coll: &Collection, probes: &[Probe<'_>]) -> Result<(), String> {
    for probe in probes {
        match probe {
            Probe::Value { field, value } => match coll.fields.get(*field) {
                None => return Err(format!("unknown field `{field}`")),
                Some(index) => validate_value(index, value, field).map_err(|e| e.to_string())?,
            },
            Probe::Name { field } => {
                if !coll.fields.contains_key(*field) {
                    return Err(format!("unknown field `{field}`"));
                }
            }
        }
    }
    Ok(())
}

/// The check of `probes` against the shadow's target schema. Each field index
/// is built at most once per call: building one can open a backend.
fn check_shadow(target: &BTreeMap<String, FieldSpec>, probes: &[Probe<'_>]) -> Result<(), String> {
    let mut built: HashMap<&str, FieldIndex> = HashMap::new();
    for probe in probes {
        match probe {
            Probe::Value { field, value } => {
                let spec = target
                    .get(*field)
                    .ok_or_else(|| format!("unknown field `{field}`"))?;
                if !built.contains_key(*field) {
                    let index = FieldIndex::from_spec(spec).map_err(|e| e.to_string())?;
                    built.insert(*field, index);
                }
                validate_value(&built[*field], value, field).map_err(|e| e.to_string())?;
            }
            Probe::Name { field } => {
                if !target.contains_key(*field) {
                    return Err(format!("unknown field `{field}`"));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
