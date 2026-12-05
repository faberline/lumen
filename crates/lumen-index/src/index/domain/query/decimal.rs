//! The decimal field's query inputs: a term value and a range lowered to exact scaled `i128` keys.

use std::ops::Bound;

use anyhow::Result;

use crate::index::domain::decimal::{parse_decimal, parse_decimal_value, DecimalError};
use crate::shared_kernel::types::document::FieldValue;
use crate::shared_kernel::types::query::{RangeBound, RangeQuery};

/// The exact scaled key that a term value on a decimal field names. Only a string is accepted.
pub(super) fn decimal_term_key(value: &FieldValue, precision: u8, scale: u8) -> Result<i128> {
    Ok(parse_decimal_value(value, precision, scale)?)
}

/// One range bound as a scaled key. A number bound is refused: a decimal range takes strings only.
fn bound_key(b: &RangeBound, precision: u8, scale: u8) -> Result<i128, DecimalError> {
    match b {
        RangeBound::Keyword(text) => parse_decimal(text, precision, scale),
        RangeBound::Number(_) => Err(DecimalError::NotAString("number")),
    }
}

/// The `(low, high)` scaled key window of a range on a decimal field, with the same operator
/// precedence as `range_bounds`: `gte` over `gt` for the low side, `lte` over `lt` for the high side.
pub(super) fn decimal_range_bounds(
    r: &RangeQuery,
    precision: u8,
    scale: u8,
) -> Result<(Bound<i128>, Bound<i128>)> {
    let low = match (&r.gte, &r.gt) {
        (Some(b), _) => Bound::Included(bound_key(b, precision, scale)?),
        (None, Some(b)) => Bound::Excluded(bound_key(b, precision, scale)?),
        (None, None) => Bound::Unbounded,
    };
    let high = match (&r.lte, &r.lt) {
        (Some(b), _) => Bound::Included(bound_key(b, precision, scale)?),
        (None, Some(b)) => Bound::Excluded(bound_key(b, precision, scale)?),
        (None, None) => Bound::Unbounded,
    };
    Ok((low, high))
}

/// True when the scaled `key` lies in the window of `r`.
pub(super) fn decimal_in_range(
    key: i128,
    r: &RangeQuery,
    precision: u8,
    scale: u8,
) -> Result<bool> {
    let (low, high) = decimal_range_bounds(r, precision, scale)?;
    let low_ok = match low {
        Bound::Included(a) => key >= a,
        Bound::Excluded(a) => key > a,
        Bound::Unbounded => true,
    };
    let high_ok = match high {
        Bound::Included(b) => key <= b,
        Bound::Excluded(b) => key < b,
        Bound::Unbounded => true,
    };
    Ok(low_ok && high_ok)
}

#[cfg(test)]
mod tests;
