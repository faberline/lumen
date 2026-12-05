//! The validation-only shadow of one collection during a rebuild (#664).

use std::collections::BTreeMap;

use crate::index::domain::dual_validation::GenerationState;
use crate::shared_kernel::types::schema::FieldSpec;

/// An open shadow generation: its target schema, its operation id and its
/// revision. It holds no documents.
#[derive(Debug, Clone, PartialEq)]
pub struct ShadowGeneration {
    pub operation_id: String,
    pub target_schema: BTreeMap<String, FieldSpec>,
    pub state: GenerationState,
}

impl ShadowGeneration {
    pub fn new(
        operation_id: &str,
        target_schema: BTreeMap<String, FieldSpec>,
        revision: u64,
    ) -> Self {
        Self {
            operation_id: operation_id.to_string(),
            target_schema,
            state: GenerationState { revision },
        }
    }
}
