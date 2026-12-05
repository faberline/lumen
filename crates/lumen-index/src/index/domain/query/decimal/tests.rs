use std::ops::Bound;

use super::*;
use crate::index::domain::decimal::DecimalError;
use crate::shared_kernel::types::document::FieldValue;
use crate::shared_kernel::types::query::{RangeBound, RangeQuery};

fn kw(text: &str) -> Option<RangeBound> {
    Some(RangeBound::Keyword(text.to_string()))
}

fn range(
    gt: Option<RangeBound>,
    gte: Option<RangeBound>,
    lt: Option<RangeBound>,
    lte: Option<RangeBound>,
) -> RangeQuery {
    RangeQuery {
        field: "p".into(),
        gt,
        gte,
        lt,
        lte,
    }
}

fn typed(err: &anyhow::Error) -> Option<&DecimalError> {
    err.downcast_ref::<DecimalError>()
}

#[test]
fn term_key_parses_a_string_at_the_field_scale() {
    let s = |text: &str| FieldValue::String(text.to_string());
    assert_eq!(decimal_term_key(&s("1.25"), 10, 2).unwrap(), 125);
    assert_eq!(decimal_term_key(&s("1.2"), 10, 2).unwrap(), 120);
    assert_eq!(decimal_term_key(&s("-1.5"), 10, 2).unwrap(), -150);
    assert_eq!(decimal_term_key(&s("10"), 10, 2).unwrap(), 1000);
}

#[test]
fn term_key_refuses_a_non_string_with_a_typed_error() {
    let number = decimal_term_key(&FieldValue::Number(1.25), 10, 2).unwrap_err();
    assert_eq!(typed(&number), Some(&DecimalError::NotAString("number")));

    let int = decimal_term_key(&FieldValue::Int64(1), 10, 2).unwrap_err();
    assert_eq!(typed(&int), Some(&DecimalError::NotAString("integer")));

    let boolean = decimal_term_key(&FieldValue::Bool(true), 10, 2).unwrap_err();
    assert_eq!(typed(&boolean), Some(&DecimalError::NotAString("boolean")));
}

#[test]
fn term_key_refuses_too_many_fraction_digits() {
    let too_many = decimal_term_key(&FieldValue::String("1.255".into()), 10, 2).unwrap_err();
    assert!(matches!(
        typed(&too_many),
        Some(DecimalError::TooManyFractionDigits { .. })
    ));

    let malformed = decimal_term_key(&FieldValue::String("abc".into()), 10, 2).unwrap_err();
    assert!(matches!(
        typed(&malformed),
        Some(DecimalError::Malformed(_))
    ));
}

#[test]
fn range_bounds_lower_each_operator() {
    let (low, high) = decimal_range_bounds(&range(None, kw("1.25"), None, None), 10, 2).unwrap();
    assert_eq!((low, high), (Bound::Included(125), Bound::Unbounded));

    let (low, _) = decimal_range_bounds(&range(kw("1.25"), None, None, None), 10, 2).unwrap();
    assert_eq!(low, Bound::Excluded(125));

    let (_, high) = decimal_range_bounds(&range(None, None, None, kw("2")), 10, 2).unwrap();
    assert_eq!(high, Bound::Included(200));

    let (_, high) = decimal_range_bounds(&range(None, None, kw("2"), None), 10, 2).unwrap();
    assert_eq!(high, Bound::Excluded(200));

    let (low, high) = decimal_range_bounds(&range(None, None, None, None), 10, 2).unwrap();
    assert_eq!((low, high), (Bound::Unbounded, Bound::Unbounded));
}

#[test]
fn range_bound_number_is_refused_with_a_typed_error() {
    let r = range(Some(RangeBound::Number(1.0)), None, None, None);
    let err = decimal_range_bounds(&r, 10, 2).unwrap_err();
    assert_eq!(typed(&err), Some(&DecimalError::NotAString("number")));
}

#[test]
fn in_range_checks_both_bounds() {
    let r = range(None, kw("1.25"), kw("2"), None);
    assert!(decimal_in_range(125, &r, 10, 2).unwrap());
    assert!(!decimal_in_range(200, &r, 10, 2).unwrap());
    assert!(!decimal_in_range(124, &r, 10, 2).unwrap());
}
