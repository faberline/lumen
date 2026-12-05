use super::{int64_range_window, int64_term_value};
use crate::index::domain::storage_error::StorageError;
use crate::shared_kernel::types::document::FieldValue;
use crate::shared_kernel::types::query::{RangeBound, RangeQuery};

const P53: i64 = 9007199254740992;

fn range(
    gt: Option<RangeBound>,
    gte: Option<RangeBound>,
    lt: Option<RangeBound>,
    lte: Option<RangeBound>,
) -> RangeQuery {
    RangeQuery {
        field: "n".into(),
        gt,
        gte,
        lt,
        lte,
    }
}

fn num(x: f64) -> Option<RangeBound> {
    Some(RangeBound::Number(x))
}

#[test]
fn term_value_int64_and_whole_number() {
    assert_eq!(
        int64_term_value("n", &FieldValue::Int64(i64::MAX)).unwrap(),
        Some(i64::MAX)
    );
    assert_eq!(
        int64_term_value("n", &FieldValue::Number(5.0)).unwrap(),
        Some(5)
    );
    assert_eq!(
        int64_term_value("n", &FieldValue::Number(-0.0)).unwrap(),
        Some(0)
    );
}

#[test]
fn term_value_that_no_i64_equals_is_none() {
    for value in [
        FieldValue::Number(5.5),
        FieldValue::Number(f64::NAN),
        FieldValue::Number(f64::INFINITY),
        FieldValue::Number(1.0e19),
    ] {
        assert_eq!(int64_term_value("n", &value).unwrap(), None, "{value:?}");
    }
}

#[test]
fn term_value_of_another_type_is_a_typed_mismatch() {
    let err = int64_term_value("n", &FieldValue::String("x".into())).unwrap_err();
    assert!(
        matches!(
            err.downcast_ref::<StorageError>(),
            Some(StorageError::TypeMismatch { field, got, .. }) if field == "n" && *got == "string"
        ),
        "{err:?}"
    );
}

#[test]
fn range_window_lowers_each_bound_kind_exactly() {
    let p = P53 as f64;
    assert_eq!(
        int64_range_window(&range(num(p), None, None, None)).unwrap(),
        Some((P53 + 1, i64::MAX))
    );
    assert_eq!(
        int64_range_window(&range(None, num(p), None, None)).unwrap(),
        Some((P53, i64::MAX))
    );
    assert_eq!(
        int64_range_window(&range(None, None, num(p), None)).unwrap(),
        Some((i64::MIN, P53 - 1))
    );
    assert_eq!(
        int64_range_window(&range(None, None, None, num(p))).unwrap(),
        Some((i64::MIN, P53))
    );
    assert_eq!(
        int64_range_window(&range(None, num(1.5), None, num(3.5))).unwrap(),
        Some((2, 3))
    );
    assert_eq!(
        int64_range_window(&range(num(1.0), None, num(3.0), None)).unwrap(),
        Some((2, 2))
    );
}

#[test]
fn range_window_saturates_and_detects_empty() {
    assert_eq!(
        int64_range_window(&range(None, None, None, num(9.3e18))).unwrap(),
        Some((i64::MIN, i64::MAX))
    );
    assert_eq!(
        int64_range_window(&range(None, num(-1e30), None, None)).unwrap(),
        Some((i64::MIN, i64::MAX))
    );
    assert_eq!(
        int64_range_window(&range(num(9.3e18), None, None, None)).unwrap(),
        None
    );
    assert_eq!(
        int64_range_window(&range(num(3.0), None, num(4.0), None)).unwrap(),
        None
    );
    assert_eq!(
        int64_range_window(&range(None, num(5.0), None, num(1.0))).unwrap(),
        None
    );
}

#[test]
fn range_window_refuses_a_string_bound_and_nan() {
    let keyword = Some(RangeBound::Keyword("a".into()));
    assert!(int64_range_window(&range(None, keyword, None, None)).is_err());
    assert!(int64_range_window(&range(None, num(f64::NAN), None, None)).is_err());
}
