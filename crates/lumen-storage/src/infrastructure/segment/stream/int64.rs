//! Int64 seal: from a scalar projection or from a composed view.

use std::path::Path;

use anyhow::Result;

use crate::infrastructure::composed_segment::ComposedSegmentReader;
use crate::infrastructure::segment::format::{header_block, present_column_ref};
use crate::infrastructure::segment::stream::projection_columns::write_present_projection;
use crate::infrastructure::segment::stream::scalar_projection::Int64StreamProjection;
use crate::infrastructure::segment::stream::var_writer::write_counted;
use crate::infrastructure::segment::stream::{
    stream_atomic, write_present_stream, write_stream_directory,
};
use crate::infrastructure::segment::*;

/// Stream the effective Int64 forward column and its presence bits.
pub fn write_int64_stream(path: &Path, seq: u64, view: &ComposedSegmentReader) -> Result<()> {
    let n_docs = view.n_docs();
    stream_atomic(path, |out, at| {
        write_counted(out, at, &header_block(seq, n_docs, 0, 0))?;
        let int64_off = *at;
        for id in 0..n_docs {
            write_counted(
                out,
                at,
                &view
                    .int64_at(id)
                    .map(|v| v as u64)
                    .unwrap_or(0)
                    .to_le_bytes(),
            )?;
        }
        let int64_len = *at - int64_off;
        let (present_off, present_len, words) =
            write_present_stream(out, at, n_docs, |id| view.int64_at(id).is_some())?;
        write_stream_directory(
            out,
            at,
            vec![
                ColumnRef {
                    name: "int64".to_owned(),
                    role: ROLE_INT64,
                    byte_offset: int64_off,
                    byte_len: int64_len,
                    elem_count: n_docs as u64,
                    width: 8,
                    codec: CODEC_FIXED,
                    skip_index: Vec::new(),
                },
                present_column_ref(present_off, present_len, words),
            ],
        )
    })
}

/// Stream the Int64 forward column and presence bits from any projection.
pub fn write_int64_projection<V: Int64StreamProjection>(
    path: &Path,
    seq: u64,
    view: &V,
) -> Result<()> {
    let n_docs = view.n_docs();
    stream_atomic(path, |out, at| {
        write_counted(out, at, &header_block(seq, n_docs, 0, 0))?;
        let int64_off = *at;
        for id in 0..n_docs {
            let mut value = None;
            view.int64_row(id, &mut |v| {
                value = v;
                Ok(())
            })?;
            write_counted(out, at, &value.map(|v| v as u64).unwrap_or(0).to_le_bytes())?;
        }
        let int64_len = *at - int64_off;
        let (present_off, present_len, words) = write_present_projection(out, at, n_docs, |id| {
            let mut yes = false;
            view.int64_row(id, &mut |v| {
                yes = v.is_some();
                Ok(())
            })?;
            Ok(yes)
        })?;
        write_stream_directory(
            out,
            at,
            vec![
                ColumnRef {
                    name: "int64".to_owned(),
                    role: ROLE_INT64,
                    byte_offset: int64_off,
                    byte_len: int64_len,
                    elem_count: n_docs as u64,
                    width: 8,
                    codec: CODEC_FIXED,
                    skip_index: Vec::new(),
                },
                present_column_ref(present_off, present_len, words),
            ],
        )
    })
}

impl Int64StreamProjection for ComposedSegmentReader {
    fn n_docs(&self) -> u32 {
        ComposedSegmentReader::n_docs(self)
    }
    fn int64_row(&self, row: u32, emit: &mut dyn FnMut(Option<i64>) -> Result<()>) -> Result<()> {
        emit(self.int64_at(row))
    }
}
