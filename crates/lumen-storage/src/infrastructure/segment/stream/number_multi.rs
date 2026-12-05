//! Multi number seal: from a multi number projection or from a composed view.

use std::path::Path;

use anyhow::Result;

use crate::infrastructure::composed_segment::ComposedSegmentReader;
use crate::infrastructure::segment::format::{header_block, present_column_ref};
use crate::infrastructure::segment::number_multi_writer::normalize_number_multi;
use crate::infrastructure::segment::stream::projection_columns::write_present_projection;
use crate::infrastructure::segment::stream::scalar_projection::NumberMultiStreamProjection;
use crate::infrastructure::segment::stream::var_writer::write_counted;
use crate::infrastructure::segment::stream::{stream_atomic, write_stream_directory};
use crate::infrastructure::segment::{
    ColumnRef, CODEC_FIXED, ROLE_NUMBER_MULTI_OFFSETS, ROLE_NUMBER_MULTI_VALUES,
};

/// The normalized values of doc `id` (sorted, de-duplicated); an absent row or an
/// empty list gives an empty vector.
fn normalized_row<V: NumberMultiStreamProjection>(view: &V, id: u32) -> Result<Vec<f64>> {
    let mut row = Vec::new();
    view.number_multi_row(id, &mut |values| {
        row = values
            .map(|vals| normalize_number_multi(&vals))
            .unwrap_or_default();
        Ok(())
    })?;
    Ok(row)
}

/// Stream the effective multi number columns and their presence bits from any
/// projection. The offsets are written first, then the values, then the bits.
pub fn write_number_multi_projection<V: NumberMultiStreamProjection>(
    path: &Path,
    seq: u64,
    view: &V,
) -> Result<()> {
    let n_docs = view.n_docs();
    stream_atomic(path, |out, at| {
        write_counted(out, at, &header_block(seq, n_docs, 0, 0))?;

        // Pass 1: offsets, u64[n_docs + 1], the running total of values.
        let offsets_off = *at;
        let mut total: u64 = 0;
        write_counted(out, at, &total.to_le_bytes())?;
        for id in 0..n_docs {
            total += normalized_row(view, id)?.len() as u64;
            write_counted(out, at, &total.to_le_bytes())?;
        }
        let offsets_len = *at - offsets_off;

        // Pass 2: values, the f64 bits of each doc's values in order.
        let values_off = *at;
        for id in 0..n_docs {
            for value in normalized_row(view, id)? {
                write_counted(out, at, &value.to_bits().to_le_bytes())?;
            }
        }
        let values_len = *at - values_off;

        let (present_off, present_len, words) = write_present_projection(out, at, n_docs, |id| {
            Ok(!normalized_row(view, id)?.is_empty())
        })?;
        write_stream_directory(
            out,
            at,
            vec![
                ColumnRef {
                    name: "number_multi_offsets".to_owned(),
                    role: ROLE_NUMBER_MULTI_OFFSETS,
                    byte_offset: offsets_off,
                    byte_len: offsets_len,
                    elem_count: n_docs as u64 + 1,
                    width: 8,
                    codec: CODEC_FIXED,
                    skip_index: Vec::new(),
                },
                ColumnRef {
                    name: "number_multi_values".to_owned(),
                    role: ROLE_NUMBER_MULTI_VALUES,
                    byte_offset: values_off,
                    byte_len: values_len,
                    elem_count: total,
                    width: 8,
                    codec: CODEC_FIXED,
                    skip_index: Vec::new(),
                },
                present_column_ref(present_off, present_len, words),
            ],
        )
    })
}

/// Stream the effective multi number columns of a composed view.
pub fn write_number_multi_stream(
    path: &Path,
    seq: u64,
    view: &ComposedSegmentReader,
) -> Result<()> {
    write_number_multi_projection(path, seq, view)
}

impl NumberMultiStreamProjection for ComposedSegmentReader {
    fn n_docs(&self) -> u32 {
        ComposedSegmentReader::n_docs(self)
    }
    fn number_multi_row(
        &self,
        row: u32,
        emit: &mut dyn FnMut(Option<Vec<f64>>) -> Result<()>,
    ) -> Result<()> {
        emit(self.number_values_at(row))
    }
}
