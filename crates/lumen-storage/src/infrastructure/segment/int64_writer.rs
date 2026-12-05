//! Writes an Int64 segment.

use std::path::Path;

use anyhow::{anyhow, Context, Result};

use crate::infrastructure::segment::format::{
    append_present_bitset, finalize_and_write, header_block, present_column_ref,
};
use crate::infrastructure::segment::{page_align, ColumnRef, CODEC_FIXED, ROLE_INT64};

/// Write an Int64 column for `values` (one exact `i64` per doc id, `None` =
/// absent) to `path`. Same layout as [`write_hash_segment`](super::hash_writer::write_hash_segment):
/// the forward column stores the two's-complement bits of each `i64` as a `u64`
/// (never through `f64`) — role [`ROLE_INT64`].
pub fn write_int64_segment(path: &Path, applied_seq: u64, values: &[Option<i64>]) -> Result<()> {
    let n_docs: u32 = values
        .len()
        .try_into()
        .context("segment exceeds u32 doc capacity")?;

    let mut buf = header_block(applied_seq, n_docs, 0, 0);

    // --- FIXED-WIDTH REGION ---
    let int64_off = page_align(buf.len());
    buf.resize(int64_off, 0);

    // Int64 forward column: u64[n_docs] = the i64 bits (0 for absent).
    let int64_words: Vec<u64> = values
        .iter()
        .map(|v| v.map(|x| x as u64).unwrap_or(0))
        .collect();
    let int64_col_bytes: &[u8] = bytemuck::try_cast_slice(&int64_words)
        .map_err(|e| anyhow!("cast int64 column to bytes: {e:?}"))?;
    buf.extend_from_slice(int64_col_bytes);
    let int64_len = int64_words.len() * std::mem::size_of::<u64>();

    let present: Vec<bool> = values.iter().map(|v| v.is_some()).collect();
    let (present_off, present_len, n_words) = append_present_bitset(&mut buf, &present)?;

    let dir = vec![
        ColumnRef {
            name: "int64".to_string(),
            role: ROLE_INT64,
            byte_offset: int64_off as u64,
            byte_len: int64_len as u64,
            elem_count: n_docs as u64,
            width: 8,
            codec: CODEC_FIXED,
            skip_index: Vec::new(),
        },
        present_column_ref(present_off, present_len, n_words),
    ];
    finalize_and_write(path, buf, dir)
}
