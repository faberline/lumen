//! Idempotency-ledger operations as Raft commands.
//!
//! A ledger command has its own magic `LILC`, so it never collides with a
//! `WalRecord` (whose first byte is a version, 1 or 2). The leader's `now`
//! travels inside the command: every replica applies the same bytes and
//! reads no clock. This module is pure: no clock, no I/O.

use std::fmt;
use std::time::Duration;

use super::idempotency_ledger::PayloadDigest;

pub const MAGIC: &[u8; 4] = b"LILC";
pub const VERSION: u8 = 1;

const TAG_BEGIN: u8 = 0;
const TAG_COMPLETE: u8 = 1;
const TAG_ABORT: u8 = 2;

#[derive(Clone, PartialEq, Eq)]
pub enum LedgerCommand {
    Begin {
        key: String,
        digest: PayloadDigest,
        now: Duration,
    },
    Complete {
        key: String,
        response: Vec<u8>,
        now: Duration,
    },
    Abort {
        key: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LedgerCommandError {
    #[error("idempotency ledger command is truncated")]
    Truncated,
    #[error("idempotency ledger command has a bad magic")]
    BadMagic,
    #[error("unknown idempotency ledger command version {0}")]
    UnknownVersion(u8),
    #[error("unknown idempotency ledger command tag {0}")]
    UnknownTag(u8),
    #[error("idempotency ledger command is corrupt")]
    Corrupt,
}

impl LedgerCommand {
    pub fn is_ledger_command(bytes: &[u8]) -> bool {
        bytes.starts_with(MAGIC)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(MAGIC);
        out.push(VERSION);
        match self {
            LedgerCommand::Begin { key, digest, now } => {
                out.push(TAG_BEGIN);
                put_str(&mut out, key);
                out.extend_from_slice(digest);
                put_time(&mut out, *now);
            }
            LedgerCommand::Complete { key, response, now } => {
                out.push(TAG_COMPLETE);
                put_str(&mut out, key);
                out.extend_from_slice(&(response.len() as u32).to_le_bytes());
                out.extend_from_slice(response);
                put_time(&mut out, *now);
            }
            LedgerCommand::Abort { key } => {
                out.push(TAG_ABORT);
                put_str(&mut out, key);
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, LedgerCommandError> {
        let mut reader = Reader { bytes };
        if reader.take(4)? != MAGIC {
            return Err(LedgerCommandError::BadMagic);
        }
        let version = reader.take(1)?[0];
        if version != VERSION {
            return Err(LedgerCommandError::UnknownVersion(version));
        }
        let command = match reader.take(1)?[0] {
            TAG_BEGIN => {
                let key = reader.string()?;
                let digest: PayloadDigest = reader
                    .take(32)?
                    .try_into()
                    .map_err(|_| LedgerCommandError::Truncated)?;
                let now = reader.time()?;
                LedgerCommand::Begin { key, digest, now }
            }
            TAG_COMPLETE => {
                let key = reader.string()?;
                let len = reader.u32()? as usize;
                let response = reader.take(len)?.to_vec();
                let now = reader.time()?;
                LedgerCommand::Complete { key, response, now }
            }
            TAG_ABORT => LedgerCommand::Abort {
                key: reader.string()?,
            },
            other => return Err(LedgerCommandError::UnknownTag(other)),
        };
        if !reader.bytes.is_empty() {
            return Err(LedgerCommandError::Corrupt);
        }
        Ok(command)
    }
}

// Redacting Debug: the variant and the response length only, never the key,
// the digest or the response bytes.
impl fmt::Debug for LedgerCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LedgerCommand::Begin { .. } => f.write_str("Begin(<redacted>)"),
            LedgerCommand::Complete { response, .. } => {
                write!(f, "Complete(<{} bytes>)", response.len())
            }
            LedgerCommand::Abort { .. } => f.write_str("Abort(<redacted>)"),
        }
    }
}

fn put_str(out: &mut Vec<u8>, key: &str) {
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(key.as_bytes());
}

fn put_time(out: &mut Vec<u8>, now: Duration) {
    out.extend_from_slice(&now.as_secs().to_le_bytes());
    out.extend_from_slice(&now.subsec_nanos().to_le_bytes());
}

struct Reader<'a> {
    bytes: &'a [u8],
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], LedgerCommandError> {
        if self.bytes.len() < n {
            return Err(LedgerCommandError::Truncated);
        }
        let (head, tail) = self.bytes.split_at(n);
        self.bytes = tail;
        Ok(head)
    }

    fn u32(&mut self) -> Result<u32, LedgerCommandError> {
        let bytes: [u8; 4] = self
            .take(4)?
            .try_into()
            .map_err(|_| LedgerCommandError::Truncated)?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn u64(&mut self) -> Result<u64, LedgerCommandError> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| LedgerCommandError::Truncated)?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn string(&mut self) -> Result<String, LedgerCommandError> {
        let len = self.u32()? as usize;
        std::str::from_utf8(self.take(len)?)
            .map(str::to_owned)
            .map_err(|_| LedgerCommandError::Corrupt)
    }

    fn time(&mut self) -> Result<Duration, LedgerCommandError> {
        let secs = self.u64()?;
        let nanos = self.u32()?;
        if nanos >= 1_000_000_000 {
            return Err(LedgerCommandError::Corrupt);
        }
        Ok(Duration::new(secs, nanos))
    }
}

#[cfg(test)]
mod tests;
