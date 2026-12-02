//! One record of the write-ahead log: the mutation it carries and the wire
//! format version it was written under.

use serde::{Deserialize, Serialize};

use crate::shared_kernel::log_entry::RaftLogEntry;
use crate::shared_kernel::types::document::FieldValue;

/// Legacy on-the-wire record format version.  Existing writable operations
/// keep emitting this byte so a 0.4.30 reader sees their exact old wire form.
pub const WAL_FORMAT_VERSION: u8 = 1;

/// #3992 control-record version.  A pre-0.4.31 reader rejects this byte before
/// it attempts to decode the new command tag, making the downgrade boundary
/// explicit rather than reporting an opaque unknown-enum error.
pub const WAL_CONTROL_FORMAT_VERSION: u8 = 2;

/// One durable, ordered mutation in the log. The sequence number is
/// **not** part of the record — it is assigned by the log on publish
/// and delivered alongside the record on subscribe (`MemWal` uses the append
/// index; external-log or primary/replica backends own sequence assignment).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalRecord {
    pub version: u8,
    pub entry: RaftLogEntry,
}

impl WalRecord {
    pub fn new(entry: RaftLogEntry) -> Self {
        Self {
            version: match entry {
                RaftLogEntry::TruncateDocs { .. } | RaftLogEntry::UnindexDocs { .. } => {
                    WAL_CONTROL_FORMAT_VERSION
                }
                _ => WAL_FORMAT_VERSION,
            },
            entry,
        }
    }

    /// True when the entry holds a `FieldValue::NumberList` (an `Index` item value or a `ReplaceDocs` field value).
    pub(crate) fn has_number_list(&self) -> bool {
        match &self.entry {
            RaftLogEntry::Index { req, .. } => req
                .items
                .iter()
                .any(|item| matches!(item.value, FieldValue::NumberList(_))),
            RaftLogEntry::ReplaceDocs { req, .. } => req.docs.iter().any(|doc| {
                doc.fields
                    .values()
                    .any(|value| matches!(value, FieldValue::NumberList(_)))
            }),
            _ => false,
        }
    }

    /// Replace every `NumberList` with its `vector_form` (f32). Returns true when something changed.
    ///
    /// A staged record stores its vectors as `Vector` (f32), as before the JSON
    /// decoder kept number arrays as `NumberList` (f64). Each `NumberList` value
    /// of an index or replace item becomes the `Vector` it was stored as.
    pub(crate) fn restore_vector_values(&mut self) -> bool {
        let changed = self.has_number_list();
        match &mut self.entry {
            RaftLogEntry::Index { req, .. } => {
                for item in &mut req.items {
                    restore_vector_value(&mut item.value);
                }
            }
            RaftLogEntry::ReplaceDocs { req, .. } => {
                for doc in &mut req.docs {
                    for value in doc.fields.values_mut() {
                        restore_vector_value(value);
                    }
                }
            }
            _ => {}
        }
        changed
    }
}

fn restore_vector_value(value: &mut FieldValue) {
    if matches!(value, FieldValue::NumberList(_)) {
        *value = value.vector_form().into_owned();
    }
}
