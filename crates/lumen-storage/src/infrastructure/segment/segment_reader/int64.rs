//! Int64 lookups.

use crate::infrastructure::segment::{SegmentReader, ROLE_INT64};

impl SegmentReader {
    /// The exact `i64` of doc `id`, or `None` when `id` is out of range, the row
    /// is absent, or the column is torn or misaligned. Never panics. The value is
    /// stored as its two's-complement bits, so it is returned bit-exact.
    pub fn int64_at(&self, id: u32) -> Option<i64> {
        if !self.is_present(id) {
            return None;
        }
        let column = self.column(ROLE_INT64)?;
        let bytes = self.column_bytes(column)?;
        let words: &[u64] = bytemuck::try_cast_slice(bytes).ok()?;
        words.get(id as usize).map(|word| *word as i64)
    }
}
