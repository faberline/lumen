//! The registry of open shadow generations (#664). Validation-only: a shadow
//! holds a target schema, an operation id and a revision, never documents.

use std::collections::BTreeMap;

use anyhow::{anyhow, Result};

use crate::index::application::engine::Engine;
use crate::index::domain::schema_validation::validate_schema;
use crate::index::domain::shadow_generation::ShadowGeneration;
use crate::index::domain::storage_error::StorageError;
use crate::shared_kernel::types::schema::FieldSpec;

impl Engine {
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
        shadows.insert(
            collection.to_string(),
            ShadowGeneration::new(operation_id, target_schema, revision),
        );
        Ok(())
    }

    /// Close the shadow of `collection`. True when one was open.
    pub fn end_shadow(&self, collection: &str) -> bool {
        self.shadows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(collection)
            .is_some()
    }
}

#[cfg(test)]
mod tests;
