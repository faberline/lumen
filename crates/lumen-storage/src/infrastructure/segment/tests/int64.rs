use std::sync::Arc;

use crate::infrastructure::composed_segment::ComposedSegmentReader;
use crate::infrastructure::segment::int64_writer::write_int64_segment;
use crate::infrastructure::segment::number_writer::write_number_segment;
use crate::infrastructure::segment::stream::int64::{write_int64_projection, write_int64_stream};
use crate::infrastructure::segment::tests::tmp_path;
use crate::infrastructure::segment::SegmentReader;

/// Rows shared by the round-trip and seal tests. Row 2 and row 3 differ only in
/// the last bit, so a cast through `f64` would make them read back equal.
fn shared_rows() -> Vec<Option<i64>> {
    vec![
        Some(i64::MIN),
        Some(i64::MAX),
        Some(9007199254740993),
        Some(9007199254740992),
        Some(0),
        Some(-1),
        None,
    ]
}

#[test]
fn int64_round_trip_is_exact_and_absent_row_is_none() {
    let path = tmp_path("int64-round-trip");
    let rows = shared_rows();
    write_int64_segment(&path, 42, &rows).unwrap();

    let r = SegmentReader::open(&path).unwrap();
    assert_eq!(r.applied_seq(), 42);
    assert_eq!(r.n_docs(), 7);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(r.int64_at(i as u32), *row, "row {i}");
    }
    assert_eq!(r.int64_at(2), Some(9007199254740993));
    assert_eq!(r.int64_at(3), Some(9007199254740992));
    assert_ne!(r.int64_at(2), r.int64_at(3));
    assert_eq!(r.int64_at(4), Some(0)); // present zero != absent
    assert_eq!(r.int64_at(6), None); // absent row
    assert_eq!(r.int64_at(7), None); // id >= n_docs
    assert_eq!(r.int64_at(u32::MAX), None);

    std::fs::remove_file(&path).ok();
}

#[test]
fn int64_stream_and_projection_write_the_same_values() {
    let dir = tempfile::tempdir().unwrap();
    let rows = shared_rows();
    let base = dir.path().join("base");
    write_int64_segment(&base, 4, &rows).unwrap();
    let view = ComposedSegmentReader::from_base(Arc::new(SegmentReader::open(&base).unwrap()));

    let stream_path = dir.path().join("stream");
    write_int64_stream(&stream_path, 33, &view).unwrap();
    let projected_path = dir.path().join("projected");
    write_int64_projection(&projected_path, 33, &view).unwrap();

    let stream = SegmentReader::open(&stream_path).unwrap();
    let projected = SegmentReader::open(&projected_path).unwrap();
    assert_eq!(stream.n_docs(), 7);
    assert_eq!(projected.n_docs(), 7);
    assert_eq!(stream.applied_seq(), 33);
    assert_eq!(projected.applied_seq(), 33);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(stream.int64_at(i as u32), *row, "stream row {i}");
        assert_eq!(projected.int64_at(i as u32), *row, "projected row {i}");
    }
}

#[test]
fn int64_stream_resolves_a_layered_update() {
    let dir = tempfile::tempdir().unwrap();
    let base_path = dir.path().join("base");
    write_int64_segment(&base_path, 4, &[Some(i64::MIN), Some(7), None]).unwrap();
    let delta_path = dir.path().join("delta");
    write_int64_segment(&delta_path, 5, &[Some(i64::MAX), None, Some(-1)]).unwrap();
    let view = ComposedSegmentReader::from_base(Arc::new(SegmentReader::open(&base_path).unwrap()))
        .with_delta(
            Arc::new(SegmentReader::open(&delta_path).unwrap()),
            vec![0, 1, 4],
        )
        .unwrap();
    let path = dir.path().join("stream");
    write_int64_stream(&path, 8, &view).unwrap();

    let reader = SegmentReader::open(&path).unwrap();
    assert_eq!(reader.n_docs(), 5);
    assert_eq!(reader.int64_at(0), Some(i64::MAX));
    assert_eq!(reader.int64_at(1), None);
    assert_eq!(reader.int64_at(2), None);
    assert_eq!(reader.int64_at(4), Some(-1));
}

#[test]
fn number_segment_is_unchanged_and_has_no_int64_column() {
    let path = tmp_path("int64-neg-control");
    write_number_segment(&path, 7, &[Some(1.5), None, Some(-3.0)]).unwrap();

    let r = SegmentReader::open(&path).unwrap();
    assert_eq!(r.number_at(0), Some(1.5));
    assert_eq!(r.number_at(1), None);
    assert_eq!(r.number_at(2), Some(-3.0));
    assert_eq!(r.int64_at(0), None); // no ROLE_INT64 column
    assert_eq!(r.int64_at(2), None);

    std::fs::remove_file(&path).ok();

    let int_path = tmp_path("int64-no-number-column");
    write_int64_segment(&int_path, 1, &[Some(5)]).unwrap();
    let ri = SegmentReader::open(&int_path).unwrap();
    assert_eq!(ri.number_at(0), None); // no ROLE_NUMBER column

    std::fs::remove_file(&int_path).ok();
}

#[test]
fn int64_projection_of_an_empty_segment() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("base");
    write_int64_segment(&base, 1, &[]).unwrap();
    let view = ComposedSegmentReader::from_base(Arc::new(SegmentReader::open(&base).unwrap()));

    let stream_path = dir.path().join("stream");
    write_int64_stream(&stream_path, 2, &view).unwrap();
    let projected_path = dir.path().join("projected");
    write_int64_projection(&projected_path, 2, &view).unwrap();

    for path in [&stream_path, &projected_path] {
        let r = SegmentReader::open(path).unwrap();
        assert_eq!(r.n_docs(), 0);
        assert_eq!(r.int64_at(0), None);
    }
}
