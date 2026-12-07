//! The registry of open shadow generations (#664). Validation-only: a shadow
//! holds a target schema, an operation id and a revision, never documents.
//! With a rebuild store set (#712) the shadow is also recorded durably, so it
//! can be reopened after a restart.

use std::collections::BTreeMap;

use anyhow::{anyhow, Result};

use crate::index::application::engine::Engine;
use crate::index::domain::schema_validation::validate_schema;
use crate::index::domain::shadow_generation::ShadowGeneration;
use crate::index::domain::storage_error::StorageError;
use crate::persistence::infrastructure::rebuild_operation_store::RebuildOperationStore;
use crate::shared_kernel::types::schema::FieldSpec;

impl Engine {
    /// Set the durable store of rebuild operations. Shadows opened afterwards
    /// are recorded in it (#712).
    pub fn set_rebuild_store(&self, store: RebuildOperationStore) {
        *self
            .rebuild_store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(store);
    }

    fn rebuild_store(&self) -> Option<RebuildOperationStore> {
        self.rebuild_store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Open a shadow for `collection`. Fails when the collection does not
    /// exist (or is soft-deleted) or a shadow is already open for it. The
    /// shadow starts at the active revision of the collection.
    pub fn begin_shadow(
        &self,
        collection: &str,
        operation_id: &str,
        target_schema: BTreeMap<String, FieldSpec>,
    ) -> Result<()> {
        validate_schema(&target_schema)?;
        let revision = {
            let state = self.state.read().map_err(|_| anyhow!("state poisoned"))?;
            match state.collections.get(collection) {
                Some(coll) if coll.deleted_at.is_none() => coll.data_version,
                _ => return Err(StorageError::CollectionNotFound(collection.to_string()).into()),
            }
        };
        let mut shadows = self
            .shadows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if shadows.contains_key(collection) {
            return Err(StorageError::ShadowAlreadyOpen(collection.to_string()).into());
        }
        if let Some(store) = self.rebuild_store() {
            let mut op = store.begin(collection, operation_id)?;
            store.record_shadow(&mut op, target_schema.clone(), revision)?;
        }
        shadows.insert(
            collection.to_string(),
            ShadowGeneration::new(operation_id, target_schema, revision),
        );
        Ok(())
    }

    /// Close the shadow of `collection`. True when one was open. With a
    /// rebuild store set, the recorded shadow is cleared too (#712).
    pub fn end_shadow(&self, collection: &str) -> Result<bool> {
        let was_open = self
            .shadows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(collection)
            .is_some();
        if was_open {
            if let Some(store) = self.rebuild_store() {
                if let Some(mut op) = store.load(collection)? {
                    store.clear_shadow(&mut op)?;
                }
            }
        }
        Ok(was_open)
    }

    /// Reopen the shadow of `collection` from its recorded schema and revision
    /// (#712). True when a non-terminal operation with a recorded shadow was
    /// reopened; false when there is no store, no record, or no recorded shadow.
    pub fn resume_shadow(&self, collection: &str) -> Result<bool> {
        let Some(store) = self.rebuild_store() else {
            return Ok(false);
        };
        let Some(op) = store.load(collection)? else {
            return Ok(false);
        };
        if op.phase.is_terminal() {
            return Ok(false);
        }
        let (Some(schema), Some(revision)) = (op.shadow_target_schema, op.shadow_revision) else {
            return Ok(false);
        };
        let mut shadows = self
            .shadows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        {
            let state = self.state.read().map_err(|_| anyhow!("state poisoned"))?;
            match state.collections.get(collection) {
                Some(coll) if coll.deleted_at.is_none() => {}
                _ => return Err(StorageError::CollectionNotFound(collection.to_string()).into()),
            }
        }
        if shadows.contains_key(collection) {
            return Err(StorageError::ShadowAlreadyOpen(collection.to_string()).into());
        }
        shadows.insert(
            collection.to_string(),
            ShadowGeneration::new(&op.operation_id, schema, revision),
        );
        Ok(true)
    }

    /// Persist the shadow revision of `collection` after an accepted write
    /// (#712). Does nothing without a store or without a recorded open shadow.
    pub(super) fn persist_shadow_revision(&self, collection: &str, revision: u64) -> Result<()> {
        let Some(store) = self.rebuild_store() else {
            return Ok(());
        };
        let Some(mut op) = store.load(collection)? else {
            return Ok(());
        };
        if op.phase.is_terminal() {
            return Ok(());
        }
        let Some(schema) = op.shadow_target_schema.clone() else {
            return Ok(());
        };
        store.record_shadow(&mut op, schema, revision)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
