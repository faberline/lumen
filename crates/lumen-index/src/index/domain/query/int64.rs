//! The int64 field's query inputs: a term value and a range lowered to exact i64.

use anyhow::{bail, Result};

use crate::index::domain::storage_error::StorageError;
use crate::shared_kernel::types::document::FieldValue;
use crate::shared_kernel::types::query::{RangeBound, RangeQuery};
use crate::shared_kernel::types::schema::FieldType;

const TWO_POW_53: f64 = 9007199254740992.0;

/// The exact i64 that a term value on an int64 field names, `None` when no i64 can equal it.
pub(super) fn int64_term_value(field: &str, value: &FieldValue) -> Result<Option<i64>> {
    match value {
        FieldValue::Int64(v) => Ok(Some(*v)),
        FieldValue::Number(x) => {
            if x.is_finite() && x.fract() == 0.0 && x.abs() <= TWO_POW_53 {
                Ok(Some(*x as i64))
            } else {
                Ok(None)
            }
        }
        other => {
            let got = match other {
                FieldValue::String(_) => "string",
                FieldValue::Bool(_) => "boolean",
                _ => "list",
            };
            Err(StorageError::TypeMismatch {
                field: field.to_string(),
                expected: FieldType::Int64,
                got,
            }
            .into())
        }
    }
}

/// The inclusive `(low, high)` i64 window of a range on an int64 field; `None` when it is empty.
pub(super) fn int64_range_window(r: &RangeQuery) -> Result<Option<(i64, i64)>> {
    let number = |b: &RangeBound| -> Result<f64> {
        match b {
            RangeBound::Number(x) if x.is_nan() => {
                bail!("range query on field `{}` has a NaN bound", r.field)
            }
            RangeBound::Number(x) => Ok(*x),
            RangeBound::Keyword(_) => bail!(
                "range query on field `{}` expects a numeric bound (the field is `int64`-typed), got a string",
                r.field
            ),
        }
    };
    // `as i128` saturates on an infinite bound; the saturating steps keep `lt -inf` and `gt +inf` in range.
    let mut lo = i64::MIN as i128;
    let mut hi = i64::MAX as i128;
    if let Some(b) = &r.gte {
        lo = lo.max(number(b)?.ceil() as i128);
    }
    if let Some(b) = &r.gt {
        lo = lo.max((number(b)?.floor() as i128).saturating_add(1));
    }
    if let Some(b) = &r.lte {
        hi = hi.min(number(b)?.floor() as i128);
    }
    if let Some(b) = &r.lt {
        hi = hi.min((number(b)?.ceil() as i128).saturating_sub(1));
    }
    if lo > hi {
        Ok(None)
    } else {
        Ok(Some((lo as i64, hi as i64)))
    }
}

/// True when `value` lies in the window of `r`.
pub(super) fn int64_in_range(value: i64, r: &RangeQuery) -> Result<bool> {
    Ok(int64_range_window(r)?.is_some_and(|(lo, hi)| (lo..=hi).contains(&value)))
}

#[cfg(test)]
mod tests;
