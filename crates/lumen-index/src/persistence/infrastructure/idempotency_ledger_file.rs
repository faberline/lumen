//! The idempotency ledger on disk: one file beside the segment files, written
//! atomically and read back with a typed error for a torn or corrupt file (#592).
//!
//! File layout: the magic `LIDL`, the body length (u32, little endian), the
//! body (`IdempotencyLedger::encode`) and the CRC32 of the body (u32, little
//! endian). A write goes to a temp file, which is fsynced and renamed over the
//! live file; then the directory is fsynced. The file holds only what `encode`
//! returns: keys, payload digests and response bytes. This module never logs a
//! key, a digest or a response.

use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};

use crate::ingest::domain::idempotency_ledger::{IdempotencyLedger, LedgerError};

#[allow(dead_code)] // used by #593 and #594
pub(in crate::persistence) const LEDGER_FILE: &str = "idempotency_ledger.bin";
const LEDGER_TEMP_FILE: &str = "idempotency_ledger.bin.tmp";
const MAGIC: &[u8; 4] = b"LIDL";
const HEADER_LEN: usize = 8; // magic + u32 length
const TRAILER_LEN: usize = 4; // u32 CRC32

#[allow(dead_code)] // used by #593 and #594
#[derive(Debug, thiserror::Error)]
pub(in crate::persistence) enum LedgerFileError {
    #[error("idempotency ledger file is torn or has a bad checksum")]
    Torn,
    #[error("idempotency ledger file is corrupt: {0}")]
    Corrupt(LedgerError),
    #[error("idempotency ledger file I/O failed: {0}")]
    Io(#[from] std::io::Error),
}

/// Writes the ledger atomically: temp file, fsync, rename, directory fsync.
#[allow(dead_code)] // used by #593 and #594
pub(in crate::persistence) fn write_ledger_file(
    dir: &Path,
    ledger: &IdempotencyLedger,
) -> Result<()> {
    let body = ledger.encode();
    anyhow::ensure!(
        body.len() <= u32::MAX as usize,
        "idempotency ledger encodes to more than u32::MAX bytes"
    );
    let mut bytes = Vec::with_capacity(HEADER_LEN + body.len() + TRAILER_LEN);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&body);
    bytes.extend_from_slice(&crc32fast::hash(&body).to_le_bytes());

    let temp = dir.join(LEDGER_TEMP_FILE);
    let result =
        write_and_rename(&temp, &dir.join(LEDGER_FILE), &bytes).and_then(|()| sync_directory(dir));
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

/// Reads the ledger back. A missing file is `Ok(None)`. A torn file, a bad
/// magic, a length that does not match the file size or a CRC mismatch is
/// `Torn`; a body that `decode` rejects is `Corrupt`. Entries older than the
/// retention are dropped on a good load.
#[allow(dead_code)] // used by #593 and #594
pub(in crate::persistence) fn read_ledger_file(
    dir: &Path,
    now: Duration,
) -> Result<Option<IdempotencyLedger>, LedgerFileError> {
    let bytes = match std::fs::read(dir.join(LEDGER_FILE)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(LedgerFileError::Io(error)),
    };
    let body = checked_body(&bytes)?;
    let mut ledger = IdempotencyLedger::decode(body).map_err(LedgerFileError::Corrupt)?;
    ledger.gc(now);
    Ok(Some(ledger))
}

/// Checks the header, the length against the real file size and the CRC, and
/// returns the body. Nothing is allocated from the length field.
fn checked_body(bytes: &[u8]) -> Result<&[u8], LedgerFileError> {
    if bytes.len() < HEADER_LEN + TRAILER_LEN || !bytes.starts_with(MAGIC) {
        return Err(LedgerFileError::Torn);
    }
    let len = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    let expected = HEADER_LEN
        .checked_add(len)
        .and_then(|n| n.checked_add(TRAILER_LEN));
    if expected != Some(bytes.len()) {
        return Err(LedgerFileError::Torn);
    }
    let body = &bytes[HEADER_LEN..HEADER_LEN + len];
    let trailer = &bytes[bytes.len() - TRAILER_LEN..];
    let stored = u32::from_le_bytes([trailer[0], trailer[1], trailer[2], trailer[3]]);
    if crc32fast::hash(body) != stored {
        return Err(LedgerFileError::Torn);
    }
    Ok(body)
}

fn write_and_rename(temp: &Path, path: &Path, bytes: &[u8]) -> Result<()> {
    {
        let mut file = File::create(temp).context("write idempotency ledger temp file")?;
        file.write_all(bytes)
            .context("write idempotency ledger temp file")?;
        file.sync_all()
            .context("sync idempotency ledger temp file")?;
    }
    std::fs::rename(temp, path).context("rename idempotency ledger temp file")?;
    Ok(())
}

fn sync_directory(dir: &Path) -> Result<()> {
    File::open(dir)
        .context("open directory of idempotency ledger")?
        .sync_all()
        .context("sync directory of idempotency ledger")?;
    Ok(())
}

#[cfg(test)]
mod tests;
