//! Pure decision for activating, finalizing and rolling back a compatibility
//! capability: no I/O, no HTTP, no async, and it never routes data or reads a
//! member's version for routing.
//!
//! Every operation is a compare-and-swap on the generation. It checks first
//! and writes last, so a refusal leaves the state unchanged.

use std::collections::BTreeSet;

use crate::index::domain::capability_report::CapabilityReport;

/// The state of the activation machine.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ActivationState {
    generation: u64,
    active: BTreeSet<String>,
    compatibility_finalized: bool,
    durable_format_finalized: bool,
}

/// A refusal. Each variant has a fixed Display text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ActivationError {
    #[error("stale generation: expected {expected}, state is at {actual}")]
    StaleGeneration { expected: u64, actual: u64 },
    #[error("the effective compatibility version is not finalized")]
    CompatibilityNotFinalized,
    #[error(
        "capability `{capability}` is not supported by every expected member with a fresh report"
    )]
    NotConverged { capability: String },
    #[error("the effective compatibility version is already finalized")]
    CompatibilityAlreadyFinalized,
    #[error("the durable format is already finalized")]
    DurableFormatAlreadyFinalized,
    #[error("rollback is refused after the durable format is finalized")]
    RollbackAfterDurableFinalization,
}

impl ActivationState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Rebuild a state from its stored parts (for example a status that a
    /// reconcile read back). The parts are taken as they are: no rule is
    /// checked here, so the next operation still checks the generation.
    pub fn from_parts(
        generation: u64,
        active: impl IntoIterator<Item = String>,
        compatibility_finalized: bool,
        durable_format_finalized: bool,
    ) -> Self {
        Self {
            generation,
            active: active.into_iter().collect(),
            compatibility_finalized,
            durable_format_finalized,
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn active_capabilities(&self) -> Vec<String> {
        self.active.iter().cloned().collect()
    }

    pub fn is_active(&self, capability: &str) -> bool {
        self.active.contains(capability)
    }

    pub fn compatibility_finalized(&self) -> bool {
        self.compatibility_finalized
    }

    pub fn durable_format_finalized(&self) -> bool {
        self.durable_format_finalized
    }

    /// Activate `capability`. Refused unless the compatibility version is
    /// finalized and `report` shows the capability for every expected member.
    pub fn activate(
        &mut self,
        expected_generation: u64,
        capability: &str,
        report: &CapabilityReport,
    ) -> Result<(), ActivationError> {
        self.check_generation(expected_generation)?;
        if !self.compatibility_finalized {
            return Err(ActivationError::CompatibilityNotFinalized);
        }
        if !report.active_capabilities().iter().any(|c| c == capability) {
            return Err(ActivationError::NotConverged {
                capability: capability.to_string(),
            });
        }
        self.active.insert(capability.to_string());
        self.advance();
        Ok(())
    }

    pub fn finalize_compatibility(
        &mut self,
        expected_generation: u64,
    ) -> Result<(), ActivationError> {
        self.check_generation(expected_generation)?;
        if self.compatibility_finalized {
            return Err(ActivationError::CompatibilityAlreadyFinalized);
        }
        self.compatibility_finalized = true;
        self.advance();
        Ok(())
    }

    pub fn finalize_durable_format(
        &mut self,
        expected_generation: u64,
    ) -> Result<(), ActivationError> {
        self.check_generation(expected_generation)?;
        if !self.compatibility_finalized {
            return Err(ActivationError::CompatibilityNotFinalized);
        }
        if self.durable_format_finalized {
            return Err(ActivationError::DurableFormatAlreadyFinalized);
        }
        self.durable_format_finalized = true;
        self.advance();
        Ok(())
    }

    /// Roll back: clears the active set and un-finalizes the compatibility
    /// version. Refused once the durable format is finalized.
    pub fn rollback(&mut self, expected_generation: u64) -> Result<(), ActivationError> {
        self.check_generation(expected_generation)?;
        if self.durable_format_finalized {
            return Err(ActivationError::RollbackAfterDurableFinalization);
        }
        self.active.clear();
        self.compatibility_finalized = false;
        self.advance();
        Ok(())
    }

    fn check_generation(&self, expected: u64) -> Result<(), ActivationError> {
        if expected != self.generation {
            return Err(ActivationError::StaleGeneration {
                expected,
                actual: self.generation,
            });
        }
        Ok(())
    }

    fn advance(&mut self) {
        self.generation = self.generation.saturating_add(1);
    }
}

#[cfg(test)]
mod tests;
