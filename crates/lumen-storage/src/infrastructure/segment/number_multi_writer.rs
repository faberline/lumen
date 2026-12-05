//! Writes a multi number segment: every value of a `multi` number field, per doc.

use std::path::Path;

use anyhow::{anyhow, Context, Result};

use crate::infrastructure::segment::format::{
    append_present_bitset, finalize_and_write, header_block, present_column_ref, sortable_bits,
};
use crate::infrastructure::segment::{
    page_align, ColumnRef, CODEC_FIXED, ROLE_NUMBER_MULTI_OFFSETS, ROLE_NUMBER_MULTI_VALUES,
};

/// The values of one doc, as the multi layout stores them: sorted by
/// [`sortable_bits`] (the order of `SortableF64`) and de-duplicated by equal
/// `sortable_bits`, so `-0.0` and `0.0` stay two values.
pub(super) fn normalize_number_multi(values: &[f64]) -> Vec<f64> {
    let mut out = values.to_vec();
    out.sort_by_key(|v| sortable_bits(*v));
    out.dedup_by_key(|v| sortable_bits(*v));
    out
}

/// Write a multi number segment for `rows` (one entry per doc id; `None` and an
/// empty list both mean no value) to `path`. Layout: `ROLE_NUMBER_MULTI_OFFSETS`
/// (`u64[n_docs + 1]`), `ROLE_NUMBER_MULTI_VALUES` (`u64[total]`, the `f64` bits),
/// and the present bitset (a doc holds a bit when it has at least one value).
pub fn write_number_multi_segment(
    path: &Path,
    applied_seq: u64,
    rows: &[Option<Vec<f64>>],
) -> Result<()> {
    let n_docs: u32 = rows
        .len()
        .try_into()
        .context("segment exceeds u32 doc capacity")?;

    let mut offsets: Vec<u64> = Vec::with_capacity(rows.len() + 1);
    offsets.push(0);
    let mut bits: Vec<u64> = Vec::new();
    let mut present: Vec<bool> = Vec::with_capacity(rows.len());
    for row in rows {
        let values = row
            .as_deref()
            .map(normalize_number_multi)
            .unwrap_or_default();
        bits.extend(values.iter().map(|v| v.to_bits()));
        offsets.push(bits.len() as u64);
        present.push(!values.is_empty());
    }

    let mut buf = header_block(applied_seq, n_docs, 0, 0);

    // --- FIXED-WIDTH REGION ---
    let offsets_off = page_align(buf.len());
    buf.resize(offsets_off, 0);
    let offsets_bytes: &[u8] = bytemuck::try_cast_slice(&offsets)
        .map_err(|e| anyhow!("cast number multi offsets to bytes: {e:?}"))?;
    buf.extend_from_slice(offsets_bytes);
    let offsets_len = offsets.len() * std::mem::size_of::<u64>();

    // The offsets column is a whole number of 8-byte words, so the values column
    // that follows it stays 8-byte aligned.
    let values_off = buf.len();
    let values_bytes: &[u8] = bytemuck::try_cast_slice(&bits)
        .map_err(|e| anyhow!("cast number multi values to bytes: {e:?}"))?;
    buf.extend_from_slice(values_bytes);
    let values_len = bits.len() * std::mem::size_of::<u64>();

    let (present_off, present_len, n_words) = append_present_bitset(&mut buf, &present)?;

    let dir = vec![
        ColumnRef {
            name: "number_multi_offsets".to_string(),
            role: ROLE_NUMBER_MULTI_OFFSETS,
            byte_offset: offsets_off as u64,
            byte_len: offsets_len as u64,
            elem_count: offsets.len() as u64,
            width: 8,
            codec: CODEC_FIXED,
            skip_index: Vec::new(),
        },
        ColumnRef {
            name: "number_multi_values".to_string(),
            role: ROLE_NUMBER_MULTI_VALUES,
            byte_offset: values_off as u64,
            byte_len: values_len as u64,
            elem_count: bits.len() as u64,
            width: 8,
            codec: CODEC_FIXED,
            skip_index: Vec::new(),
        },
        present_column_ref(present_off, present_len, n_words),
    ];
    finalize_and_write(path, buf, dir)
}
