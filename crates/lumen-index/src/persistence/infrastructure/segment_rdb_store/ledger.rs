//! The idempotency ledger file of each generation (#593).
//!
//! A checkpoint or a background merge writes `idempotency_ledger.bin` into the
//! staged generation before publication. When the store holds a ledger, that
//! ledger is written (after expired entries are dropped). When it holds none,
//! the file of the previous generation is carried forward, with the same drop.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};

use crate::ingest::domain::idempotency_ledger::IdempotencyLedger;
use crate::persistence::infrastructure::idempotency_ledger_file::{
    read_ledger_file, write_ledger_file,
};
use crate::persistence::infrastructure::segment_rdb_store::SegmentRdbStore;

pub(in crate::persistence) type LedgerClock = Arc<dyn Fn() -> Duration + Send + Sync>;

pub(super) fn system_clock() -> LedgerClock {
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::ZERO)
    })
}

impl SegmentRdbStore {
    /// Sets the ledger that the next checkpoint writes into its generation.
    #[allow(dead_code)] // used by #594
    pub(crate) fn set_ledger(&self, ledger: IdempotencyLedger) -> Result<()> {
        let mut slot = self
            .ledger
            .lock()
            .map_err(|_| anyhow!("idempotency ledger lock poisoned"))?;
        *slot = Some(ledger);
        Ok(())
    }

    /// Replaces the clock that expires ledger entries (tests use a fixed time).
    #[cfg(test)]
    pub(crate) fn set_ledger_clock(
        &self,
        clock: impl Fn() -> Duration + Send + Sync + 'static,
    ) -> Result<()> {
        let mut slot = self
            .ledger_clock
            .lock()
            .map_err(|_| anyhow!("idempotency ledger clock lock poisoned"))?;
        *slot = Arc::new(clock);
        Ok(())
    }

    /// Writes the ledger file into a staged generation directory.
    ///
    /// The store's own ledger wins. Without one, the previous generation's
    /// file is copied forward. Both paths drop expired entries. A damaged
    /// previous file is an error: it is never dropped silently.
    pub(in crate::persistence) fn stage_ledger_file(
        &self,
        previous_dir: Option<&Path>,
        staged_dir: &Path,
    ) -> Result<()> {
        let clock = self
            .ledger_clock
            .lock()
            .map_err(|_| anyhow!("idempotency ledger clock lock poisoned"))?
            .clone();
        let now = clock();
        let mut slot = self
            .ledger
            .lock()
            .map_err(|_| anyhow!("idempotency ledger lock poisoned"))?;
        if let Some(ledger) = slot.as_mut() {
            ledger.gc(now);
            return write_ledger_file(staged_dir, ledger);
        }
        let Some(previous) = previous_dir else {
            return Ok(());
        };
        match read_ledger_file(previous, now) {
            Ok(Some(ledger)) => write_ledger_file(staged_dir, &ledger),
            Ok(None) => Ok(()),
            Err(error) => Err(anyhow::Error::from(error))
                .context("read idempotency ledger of the previous generation"),
        }
    }
}
