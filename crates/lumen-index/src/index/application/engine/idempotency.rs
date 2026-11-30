//! The engine's idempotency ledger (#594).
//!
//! The engine holds one ledger. A checkpoint hands a copy to the store, and a
//! restart installs the ledger read from the current generation.

use std::sync::MutexGuard;

use crate::index::application::engine::Engine;
use crate::ingest::domain::idempotency_ledger::IdempotencyLedger;

impl Engine {
    fn ledger_slot(&self) -> MutexGuard<'_, Option<IdempotencyLedger>> {
        self.idempotency_ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// A copy of the ledger for a checkpoint; `None` when the engine never held one.
    pub(crate) fn idempotency_ledger_snapshot(&self) -> Option<IdempotencyLedger> {
        self.ledger_slot().clone()
    }

    /// Installs the ledger read from the current generation at startup.
    pub(crate) fn install_idempotency_ledger(&self, ledger: IdempotencyLedger) {
        *self.ledger_slot() = Some(ledger);
    }

    /// Runs `f` on the ledger, creating an empty one first when there is none.
    /// Test-only: no write path uses the ledger yet (#65 and #66 do).
    #[cfg(test)]
    pub(crate) fn with_idempotency_ledger<R>(
        &self,
        f: impl FnOnce(&mut IdempotencyLedger) -> R,
    ) -> R {
        let mut slot = self.ledger_slot();
        f(slot.get_or_insert_with(IdempotencyLedger::new))
    }
}
