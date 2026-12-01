//! The engine's idempotency ledger (#594).
//!
//! The engine holds one ledger. A checkpoint hands a copy to the store, and a
//! restart installs the ledger read from the current generation.

use std::sync::MutexGuard;

use crate::index::application::engine::raft_dispatch::ApplyOutcome;
use crate::index::application::engine::Engine;
use crate::ingest::domain::idempotency_ledger::IdempotencyLedger;
use crate::ingest::domain::ledger_command::LedgerCommand;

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

    /// Applies one committed ledger command. Deterministic: the only clock is the `now` in the command.
    /// A missing ledger is created empty first.
    // Its only caller, `EngineSm::apply_ledger`, is built with `raft-wal`.
    #[cfg_attr(not(feature = "raft-wal"), allow(dead_code))]
    pub(crate) fn apply_ledger_command(
        &self,
        command: LedgerCommand,
    ) -> anyhow::Result<ApplyOutcome> {
        let mut slot = self.ledger_slot();
        let ledger = slot.get_or_insert_with(IdempotencyLedger::new);
        match command {
            LedgerCommand::Begin { key, digest, now } => {
                Ok(ApplyOutcome::LedgerBegin(ledger.begin(&key, digest, now)?))
            }
            LedgerCommand::Complete { key, response, now } => {
                ledger.complete(&key, response, now)?;
                Ok(ApplyOutcome::LedgerCompleted)
            }
            LedgerCommand::Abort { key } => Ok(ApplyOutcome::LedgerAborted(ledger.abort(&key))),
        }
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
