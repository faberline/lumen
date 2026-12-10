//! Borrowed scanner for a committed v1 fast-Index WAL command.
//!
//! This is deliberately a scanner, not another `WalRecord` decoder. It validates
//! the complete command once, retains no per-item allocation, and can rewind to
//! produce borrowed items again for a later durable staging pass.

pub mod cursor;

use anyhow::{anyhow, Result};

#[cfg(test)]
use std::cell::Cell;

use super::{WAL_FAST_INDEX, WAL_FAST_INDEX_VERSIONED, WAL_FAST_MAGIC};
use crate::ingest::domain::wal_record::WAL_FORMAT_VERSION;
use crate::ingest::infrastructure::wal::fast_index_scanner::cursor::Cursor;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ByteRange {
    start: usize,
    end: usize,
}

impl ByteRange {
    /// # Safety invariant
    ///
    /// Parse validates the full record before it returns a scanner. A later
    /// iterator only reproduces that checked layout over the same immutable
    /// bytes, including the rebased slices used by StringList iteration.
    fn validated_str(self, bytes: &[u8]) -> &str {
        // SAFETY: parse validated this record layout and UTF-8 payloads. The
        // scanner retains the same immutable bytes for every iterator pass.
        unsafe { std::str::from_utf8_unchecked(&bytes[self.start..self.end]) }
    }
}

#[cfg(test)]
thread_local! {
    static UTF8_VALIDATION_BYTES: Cell<usize> = const { Cell::new(0) };
}

fn validate_utf8(bytes: &[u8]) -> Result<&str> {
    #[cfg(test)]
    UTF8_VALIDATION_BYTES.with(|total| {
        total.set(
            total
                .get()
                .checked_add(bytes.len())
                .expect("fast WAL UTF-8 validation byte count overflow"),
        );
    });
    std::str::from_utf8(bytes).map_err(|error| anyhow!("invalid WAL fast utf8: {error}"))
}

#[cfg(test)]
fn reset_utf8_validation_bytes_for_test() {
    UTF8_VALIDATION_BYTES.with(|total| total.set(0));
}

#[cfg(test)]
fn utf8_validation_bytes_for_test() -> usize {
    UTF8_VALIDATION_BYTES.with(Cell::get)
}

/// Bounded facts from the validation pass. These are enough for a later stage
/// to reserve scanner metadata and one decoded item chunk without retaining the
/// command's values in RAM.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct FastIndexCost {
    pub(crate) wire_bytes: usize,
    pub(crate) item_count: usize,
    pub(crate) max_item_wire_bytes: usize,
    pub(crate) max_value_wire_bytes: usize,
}

/// A validated fast-Index command that borrows the Raft runtime's pinned bytes.
pub(crate) struct FastIndexScanner<'a> {
    bytes: &'a [u8],
    collection: ByteRange,
    request_id: Option<ByteRange>,
    items_start: usize,
    item_count: usize,
    cost: FastIndexCost,
}

impl<'a> FastIndexScanner<'a> {
    /// Accept only v1 fast Index tags. Control records and generic WAL records
    /// are intentionally left for the existing `WalRecord::decode` path.
    pub(crate) fn parse(bytes: &'a [u8]) -> Result<Self> {
        let mut cur = Cursor::new(bytes);
        cur.expect_magic(WAL_FAST_MAGIC)?;
        let version = cur.read_u8()?;
        anyhow::ensure!(
            version == WAL_FORMAT_VERSION,
            "fast Index scanner requires WAL v{} (got {})",
            WAL_FORMAT_VERSION,
            version,
        );
        let tag = cur.read_u8()?;
        anyhow::ensure!(
            tag == WAL_FAST_INDEX || tag == WAL_FAST_INDEX_VERSIONED,
            "fast Index scanner requires Index tag (got {tag})"
        );
        let collection = cur.read_utf8_range()?;
        let request_id = match cur.read_u8()? {
            0 => None,
            1 => Some(cur.read_utf8_range()?),
            other => return Err(anyhow!("invalid WAL fast request_id tag {other}")),
        };
        let item_count = cur.read_u32()? as usize;
        let items_start = cur.pos;
        let mut max_item_wire_bytes = 0usize;
        let mut max_value_wire_bytes = 0usize;
        for _ in 0..item_count {
            let item_start = cur.pos;
            cur.read_utf8_range()?; // external_id
            cur.read_utf8_range()?; // field
            if tag == WAL_FAST_INDEX_VERSIONED {
                match cur.read_u8()? {
                    0 => {}
                    1 => {
                        cur.read_u64()?;
                    }
                    other => return Err(anyhow!("invalid WAL fast item version tag {other}")),
                }
            }
            let value_bytes = cur.scan_value()?;
            max_value_wire_bytes = max_value_wire_bytes.max(value_bytes);
            max_item_wire_bytes = max_item_wire_bytes.max(
                cur.pos
                    .checked_sub(item_start)
                    .ok_or_else(|| anyhow!("WAL fast cursor overflow"))?,
            );
        }
        cur.expect_eof()?;
        Ok(Self {
            bytes,
            collection,
            request_id,
            items_start,
            item_count,
            cost: FastIndexCost {
                wire_bytes: bytes.len(),
                item_count,
                max_item_wire_bytes,
                max_value_wire_bytes,
            },
        })
    }

    pub(crate) fn collection_id(&self) -> &'a str {
        self.collection.validated_str(self.bytes)
    }

    pub(crate) fn request_id(&self) -> Option<&'a str> {
        self.request_id.map(|range| range.validated_str(self.bytes))
    }

    pub(crate) fn cost(&self) -> FastIndexCost {
        self.cost
    }

    /// A new iterator starts at the first item every time. It owns only a byte
    /// position and a remaining count.
    pub(crate) fn items(&self) -> FastIndexItems<'a> {
        FastIndexItems {
            bytes: self.bytes,
            pos: self.items_start,
            remaining: self.item_count,
        }
    }
}

pub struct FastIndexItems<'a> {
    bytes: &'a [u8],
    pos: usize,
    remaining: usize,
}

impl<'a> Iterator for FastIndexItems<'a> {
    type Item = FastIndexItem<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let mut cur = Cursor {
            bytes: self.bytes,
            pos: self.pos,
        };
        let external_id = cur
            .read_utf8_range_validated()
            .expect("validated fast WAL external_id");
        let field = cur
            .read_utf8_range_validated()
            .expect("validated fast WAL field");
        // The tag is encoded before `items_start`; determine version presence
        // from the byte at the fixed v1 fast-record tag position.
        let versioned = self.bytes[WAL_FAST_MAGIC.len() + 1] == WAL_FAST_INDEX_VERSIONED;
        let version = if versioned {
            match cur.read_u8().expect("validated fast WAL version tag") {
                0 => None,
                1 => Some(cur.read_u64().expect("validated fast WAL version")),
                _ => unreachable!("scanner validated fast WAL version tag"),
            }
        } else {
            None
        };
        let value = cur
            .read_value_validated()
            .expect("scanner validated fast WAL value");
        self.pos = cur.pos;
        self.remaining -= 1;
        Some(FastIndexItem {
            external_id: external_id.validated_str(self.bytes),
            field: field.validated_str(self.bytes),
            version,
            value,
        })
    }
}

#[derive(Debug)]
pub struct FastIndexItem<'a> {
    pub(crate) external_id: &'a str,
    pub(crate) field: &'a str,
    pub(crate) version: Option<u64>,
    pub(crate) value: FastIndexValue<'a>,
}

/// Values borrow the command. Vector payloads stay as wire bytes so later code
/// can stream/decode one f32 at a time. A string-list keeps its validated range
/// and can be rewound through `values()`.
#[derive(Debug)]
pub(crate) enum FastIndexValue<'a> {
    String(&'a str),
    Number(f64),
    Int64(i64),
    Bool(bool),
    Vector {
        values: &'a [u8],
        len: usize,
    },
    // No production path reads the bytes yet: a NumberList is not indexed (#652 out of scope).
    NumberList {
        #[cfg_attr(not(test), expect(dead_code))]
        values: &'a [u8],
        len: usize,
    },
    StringList(FastStringList<'a>),
}

impl<'a> FastIndexValue<'a> {
    /// True for an empty list: `Vector { len: 0, .. }`, `NumberList { len: 0, .. }`
    /// and a `StringList` of 0 values.
    /// The same rule as `FieldValue::is_missing`.
    pub(crate) fn is_missing(&self) -> bool {
        match self {
            FastIndexValue::Vector { len, .. } | FastIndexValue::NumberList { len, .. } => {
                *len == 0
            }
            FastIndexValue::StringList(list) => list.len() == 0,
            FastIndexValue::String(_)
            | FastIndexValue::Number(_)
            | FastIndexValue::Int64(_)
            | FastIndexValue::Bool(_) => false,
        }
    }

    /// The value a `number` field indexes: an `Int64` is read as its f64 value, like the live path.
    pub(crate) fn as_number(&self) -> Option<f64> {
        match self {
            FastIndexValue::Number(v) => Some(*v),
            FastIndexValue::Int64(v) => Some(*v as f64),
            FastIndexValue::String(_)
            | FastIndexValue::Bool(_)
            | FastIndexValue::Vector { .. }
            | FastIndexValue::NumberList { .. }
            | FastIndexValue::StringList(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct FastStringList<'a> {
    bytes: &'a [u8],
    count: usize,
}

impl<'a> FastStringList<'a> {
    pub(crate) fn len(&self) -> usize {
        self.count
    }

    pub(crate) fn values(self) -> FastStringValues<'a> {
        FastStringValues {
            bytes: self.bytes,
            pos: 0,
            remaining: self.count,
        }
    }
}

pub(crate) struct FastStringValues<'a> {
    bytes: &'a [u8],
    pos: usize,
    remaining: usize,
}

impl<'a> Iterator for FastStringValues<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let mut cur = Cursor {
            bytes: self.bytes,
            pos: self.pos,
        };
        let value = cur
            .read_utf8_range_validated()
            .expect("validated fast WAL string-list value");
        self.pos = cur.pos;
        self.remaining -= 1;
        Some(value.validated_str(self.bytes))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod validated_iteration_tests;
