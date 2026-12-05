use std::sync::Arc;

use crate::infrastructure::composed_segment::ComposedSegmentReader;
use crate::infrastructure::segment::number_multi_writer::write_number_multi_segment;
use crate::infrastructure::segment::number_writer::write_number_segment;
use crate::infrastructure::segment::stream::number_multi::{
    write_number_multi_projection, write_number_multi_stream,
};
use crate::infrastructure::segment::tests::tmp_path;
use crate::infrastructure::segment::SegmentReader;

/// Rows shared by the layout and seal tests. Row 3 holds `-0.0` and `0.0`, which
/// are two values; row 4 holds a duplicate.
fn shared_rows() -> Vec<Option<Vec<f64>>> {
    vec![
        Some(vec![5.0, 1.0, 5.0]),
        Some(vec![3.0, -1.0, 2.0]),
        None,
        Some(vec![0.0, -0.0]),
        Some(vec![2.5, 2.5]),
    ]
}

#[test]
fn duplicate_values_are_written_as_a_sorted_set() {
    let path = tmp_path("number-multi-sorted-set");
    write_number_multi_segment(&path, 42, &shared_rows()).unwrap();

    let r = SegmentReader::open(&path).unwrap();
    assert_eq!(r.applied_seq(), 42);
    assert_eq!(r.n_docs(), 5);
    assert!(r.is_multi_number());
    assert_eq!(r.number_values_at(0), Some(vec![1.0, 5.0]));
    assert_eq!(r.number_values_at(1), Some(vec![-1.0, 2.0, 3.0]));
    assert_eq!(r.number_values_at(2), None); // absent row
    assert_eq!(r.number_values_at(4), Some(vec![2.5]));

    let zero_bits: Vec<u64> = r
        .number_values_at(3)
        .unwrap()
        .iter()
        .map(|v| v.to_bits())
        .collect();
    assert_eq!(zero_bits, vec![(-0.0f64).to_bits(), 0.0f64.to_bits()]);

    assert_eq!(r.number_values_at(5), None); // id >= n_docs
    assert_eq!(r.number_at(0), None); // no ROLE_NUMBER column

    std::fs::remove_file(&path).ok();
}

#[test]
fn no_value_and_an_empty_list_read_back_as_missing() {
    let path = tmp_path("number-multi-missing");
    let rows = vec![None, Some(vec![]), Some(vec![4.0])];
    write_number_multi_segment(&path, 3, &rows).unwrap();

    let r = SegmentReader::open(&path).unwrap();
    assert_eq!(r.number_values_at(0), None);
    assert_eq!(r.number_values_at(1), None);
    assert_eq!(r.number_values_at(2), Some(vec![4.0]));

    std::fs::remove_file(&path).ok();
}

#[test]
fn old_single_value_column_still_loads_and_reads_the_same_values() {
    let path = tmp_path("number-multi-old-layout");
    write_number_segment(&path, 7, &[Some(1.5), None, Some(-3.0)]).unwrap();

    let r = SegmentReader::open(&path).unwrap();
    assert!(!r.is_multi_number());
    assert_eq!(r.number_at(0), Some(1.5));
    assert_eq!(r.number_at(1), None);
    assert_eq!(r.number_at(2), Some(-3.0));
    assert_eq!(r.number_values_at(0), Some(vec![1.5]));
    assert_eq!(r.number_values_at(1), None);
    assert_eq!(r.number_values_at(2), Some(vec![-3.0]));

    std::fs::remove_file(&path).ok();
}

#[test]
fn stream_and_projection_write_the_same_rows() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("base");
    write_number_multi_segment(&base, 4, &shared_rows()).unwrap();
    let base_reader = SegmentReader::open(&base).unwrap();
    let view = ComposedSegmentReader::from_base(Arc::new(SegmentReader::open(&base).unwrap()));

    let stream_path = dir.path().join("stream");
    write_number_multi_stream(&stream_path, 33, &view).unwrap();
    let projected_path = dir.path().join("projected");
    write_number_multi_projection(&projected_path, 33, &view).unwrap();

    let stream = SegmentReader::open(&stream_path).unwrap();
    let projected = SegmentReader::open(&projected_path).unwrap();
    assert_eq!(stream.applied_seq(), 33);
    assert_eq!(projected.applied_seq(), 33);
    assert_eq!(stream.n_docs(), 5);
    assert_eq!(projected.n_docs(), 5);
    for i in 0..5u32 {
        let expected = base_reader.number_values_at(i);
        assert_eq!(stream.number_values_at(i), expected, "stream row {i}");
        assert_eq!(projected.number_values_at(i), expected, "projected row {i}");
    }
}

#[test]
fn stream_resolves_a_layered_update() {
    let dir = tempfile::tempdir().unwrap();
    let base_path = dir.path().join("base");
    write_number_multi_segment(
        &base_path,
        4,
        &[Some(vec![1.0, 2.0]), Some(vec![9.0]), None],
    )
    .unwrap();
    let delta_path = dir.path().join("delta");
    write_number_multi_segment(
        &delta_path,
        5,
        &[Some(vec![3.0]), None, Some(vec![-1.0, -1.0])],
    )
    .unwrap();
    let view = ComposedSegmentReader::from_base(Arc::new(SegmentReader::open(&base_path).unwrap()))
        .with_delta(
            Arc::new(SegmentReader::open(&delta_path).unwrap()),
            vec![0, 1, 4],
        )
        .unwrap();
    let path = dir.path().join("stream");
    write_number_multi_stream(&path, 8, &view).unwrap();

    let reader = SegmentReader::open(&path).unwrap();
    assert_eq!(reader.n_docs(), 5);
    assert_eq!(reader.number_values_at(0), Some(vec![3.0]));
    assert_eq!(reader.number_values_at(1), None);
    assert_eq!(reader.number_values_at(2), None);
    assert_eq!(reader.number_values_at(3), None);
    assert_eq!(reader.number_values_at(4), Some(vec![-1.0]));
}

#[test]
fn projection_of_an_empty_segment() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("base");
    write_number_multi_segment(&base, 1, &[]).unwrap();
    let view = ComposedSegmentReader::from_base(Arc::new(SegmentReader::open(&base).unwrap()));

    let stream_path = dir.path().join("stream");
    write_number_multi_stream(&stream_path, 2, &view).unwrap();
    let projected_path = dir.path().join("projected");
    write_number_multi_projection(&projected_path, 2, &view).unwrap();

    for path in [&stream_path, &projected_path] {
        let r = SegmentReader::open(path).unwrap();
        assert_eq!(r.n_docs(), 0);
        assert_eq!(r.number_values_at(0), None);
    }
}
