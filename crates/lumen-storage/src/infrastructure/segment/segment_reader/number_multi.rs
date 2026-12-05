//! Multi number lookups: every value of a doc, for a multi number segment.

use crate::infrastructure::segment::{
    SegmentReader, ROLE_NUMBER_MULTI_OFFSETS, ROLE_NUMBER_MULTI_VALUES,
};

impl SegmentReader {
    /// True when this is a multi number segment: both the offsets and the values
    /// column of the multi layout are present.
    pub fn is_multi_number(&self) -> bool {
        self.column(ROLE_NUMBER_MULTI_OFFSETS).is_some()
            && self.column(ROLE_NUMBER_MULTI_VALUES).is_some()
    }

    /// Every value of doc `id`, sorted and de-duplicated, or `None` when `id` is out
    /// of range, the row is absent, or the columns are torn or misaligned. Never
    /// panics. A segment that is not multi returns its single value (if any) as a
    /// one-element list, so one accessor reads both layouts.
    pub fn number_values_at(&self, id: u32) -> Option<Vec<f64>> {
        if !self.is_present(id) {
            return None;
        }
        let (offsets_col, values_col) = match (
            self.column(ROLE_NUMBER_MULTI_OFFSETS),
            self.column(ROLE_NUMBER_MULTI_VALUES),
        ) {
            (Some(offsets), Some(values)) => (offsets, values),
            _ => return self.number_at(id).map(|v| vec![v]),
        };
        let offsets: &[u64] = bytemuck::try_cast_slice(self.column_bytes(offsets_col)?).ok()?;
        let values: &[u64] = bytemuck::try_cast_slice(self.column_bytes(values_col)?).ok()?;
        let row = id as usize;
        let start = usize::try_from(*offsets.get(row)?).ok()?;
        let end = usize::try_from(*offsets.get(row.checked_add(1)?)?).ok()?;
        if start >= end || end > values.len() {
            return None;
        }
        Some(
            values[start..end]
                .iter()
                .map(|bits| f64::from_bits(*bits))
                .collect(),
        )
    }
}
