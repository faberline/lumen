//! Schema and value checks: a collection's field specs before the collection is
//! created, and a value against its field's type before a replace changes
//! anything.

use std::collections::BTreeMap;

use anyhow::{anyhow, bail, Result};

use crate::index::domain::decimal::parse_decimal_value;
use crate::index::domain::field_index::FieldIndex;
use crate::index::domain::hash_index::parse_hash;
use crate::index::domain::sortable_f64::SortableF64;
use crate::index::domain::storage_error::StorageError;
use crate::shared_kernel::types::document::FieldValue;
use crate::shared_kernel::types::schema::{FieldSpec, FieldType};

#[cfg(test)]
mod tests;

pub(in crate::index) fn validate_schema(schema: &BTreeMap<String, FieldSpec>) -> Result<()> {
    for (name, spec) in schema {
        if name.is_empty() {
            bail!("field name cannot be empty");
        }
        if matches!(spec.field_type, FieldType::Text) && spec.analyzer.is_none() {
            bail!("text field `{name}` is missing analyzer (normalize() should default it)");
        }
        if !matches!(spec.field_type, FieldType::Text) && spec.analyzer.is_some() {
            bail!(
                "field `{name}` of type {:?} does not accept an analyzer",
                spec.field_type
            );
        }
        // Reject vector-specific fields on non-vector field types so
        // typos like `{type: "keyword", dim: 768}` fail loudly.
        if !matches!(spec.field_type, FieldType::Vector) {
            if spec.dim.is_some()
                || spec.metric.is_some()
                || spec.backend.is_some()
                || spec.quantize.is_some()
            {
                bail!(
                    "field `{name}` of type {:?} does not accept vector spec keys (dim/metric/backend/quantize)",
                    spec.field_type
                );
            }
        } else {
            // Eager validation so bad vector specs fail at schema time
            // rather than at index time.
            spec.vector_spec()
                .map_err(|e| anyhow!("vector field `{name}`: {e}"))?;
        }
        // `precision` and `scale` belong to `decimal` only; a decimal needs both.
        if !matches!(spec.field_type, FieldType::Decimal) {
            if spec.precision.is_some() || spec.scale.is_some() {
                bail!(
                    "field `{name}` of type {:?} does not accept decimal spec keys (precision/scale)",
                    spec.field_type
                );
            }
        } else {
            let Some(precision) = spec.precision else {
                bail!("decimal field `{name}` is missing `precision`");
            };
            let Some(scale) = spec.scale else {
                bail!("decimal field `{name}` is missing `scale`");
            };
            if !(1..=38).contains(&precision) {
                bail!("decimal field `{name}`: `precision` must be 1 to 38, got {precision}");
            }
            if scale > precision {
                bail!(
                    "decimal field `{name}`: `scale` must be 0 to precision ({precision}), got {scale}"
                );
            }
        }
    }
    Ok(())
}

pub(in crate::index) fn value_kind(v: &FieldValue) -> &'static str {
    match v {
        FieldValue::String(_) => "string",
        FieldValue::Number(_) => "number",
        FieldValue::Int64(_) => "int64",
        FieldValue::Bool(_) => "boolean",
        FieldValue::Null => "null",
        FieldValue::Vector(_) | FieldValue::NumberList(_) => "f32[]",
        FieldValue::StringList(_) => "string[]",
    }
}

/// Accepts only a JSON boolean for a boolean field. Any other value is a
/// typed type mismatch.
// used by the boolean index slice (#430)
#[allow(dead_code)]
pub(in crate::index) fn validate_boolean_value(value: &FieldValue, field_name: &str) -> Result<()> {
    match value {
        FieldValue::Bool(_) => Ok(()),
        other => Err(StorageError::TypeMismatch {
            field: field_name.to_string(),
            expected: FieldType::Boolean,
            got: value_kind(other),
        }
        .into()),
    }
}

/// Accepts an `int64` value for an `int64` field: a JSON integer (`Int64`),
/// or a `Number` that is an integer within ±2^53. `NaN` and infinity are
/// refused. Any other value is a typed type mismatch.
pub(crate) fn int64_value_ok(value: &FieldValue, field_name: &str) -> Result<()> {
    const MAX_EXACT: f64 = 9007199254740992.0;
    match value {
        FieldValue::Int64(_) => Ok(()),
        FieldValue::Number(x) if x.fract() == 0.0 && x.abs() <= MAX_EXACT => Ok(()),
        other => Err(StorageError::TypeMismatch {
            field: field_name.to_string(),
            expected: FieldType::Int64,
            got: match other {
                FieldValue::Number(_) => "number (expected an integer within 2^53)",
                _ => value_kind(other),
            },
        }
        .into()),
    }
}

/// Non-mutating type-check mirroring `apply_value`'s match arms in
/// `src/index/application/apply.rs`, used by
/// `replace_one_doc` to validate every field of a `docs:replace` item
/// *before* any mutation happens (see `replace_one_doc` for why that
/// ordering matters). Kept in sync with `apply_value`'s arms by hand: any
/// new `(FieldIndex, FieldValue)` pairing accepted there must be mirrored
/// here.
pub(in crate::index) fn validate_value(
    fi: &FieldIndex,
    value: &FieldValue,
    field_name: &str,
) -> Result<()> {
    let vector_form = value.vector_form();
    let value: &FieldValue = &vector_form;
    if value.is_missing() && !matches!(fi, FieldIndex::Vector { .. }) {
        return Ok(());
    }
    match (fi, value) {
        (FieldIndex::Text { .. }, FieldValue::String(_)) => Ok(()),
        (FieldIndex::Keyword(_), FieldValue::String(_)) => Ok(()),
        (FieldIndex::Number(_), FieldValue::Number(x)) => {
            SortableF64::for_value(*x).map_err(|e| StorageError::InvalidNumber(e.to_string()))?;
            Ok(())
        }
        (FieldIndex::Number(_), FieldValue::Int64(v)) => {
            SortableF64::for_value(*v as f64)
                .map_err(|e| StorageError::InvalidNumber(e.to_string()))?;
            Ok(())
        }
        (FieldIndex::Set(_), FieldValue::StringList(_)) => Ok(()),
        (FieldIndex::Int64(_), v) => int64_value_ok(v, field_name),
        (FieldIndex::Set(_), FieldValue::String(_)) => Err(StorageError::TypeMismatch {
            field: field_name.to_string(),
            expected: FieldType::Set,
            got: "string (expected array of strings)",
        }
        .into()),
        (FieldIndex::Vector { spec, .. }, FieldValue::Vector(v)) => {
            if v.len() as u32 != spec.dim {
                bail!(
                    "vector field `{field_name}` declared dim={} but got vector of length {}",
                    spec.dim,
                    v.len()
                );
            }
            Ok(())
        }
        (FieldIndex::Hash(_), FieldValue::String(s)) => {
            parse_hash(s)?;
            Ok(())
        }
        (
            FieldIndex::Decimal {
                precision, scale, ..
            },
            v,
        ) => {
            parse_decimal_value(v, *precision, *scale)?;
            Ok(())
        }
        (fi, v) => Err(StorageError::TypeMismatch {
            field: field_name.to_string(),
            expected: fi.field_type(),
            got: value_kind(v),
        }
        .into()),
    }
}

#[cfg(test)]
mod int64_tests {
    use super::*;
    use crate::index::domain::keyword_index::KeywordIndex;
    use crate::index::domain::number_index::NumberIndex;

    #[test]
    fn number_index_accepts_int64_as_f64() {
        let fi = FieldIndex::Number(NumberIndex::default());
        assert!(validate_value(&fi, &FieldValue::Int64(7), "count").is_ok());
    }

    #[test]
    fn keyword_index_refuses_int64() {
        let fi = FieldIndex::Keyword(KeywordIndex::default());
        assert!(validate_value(&fi, &FieldValue::Int64(7), "tag").is_err());
    }
}

#[cfg(test)]
mod int64_value_tests {
    use super::*;
    use crate::index::domain::number_index::NumberIndex;

    #[test]
    fn int64_field_accepts_int64_and_exact_integral_number() {
        assert!(int64_value_ok(&FieldValue::Int64(5), "n").is_ok());
        assert!(int64_value_ok(&FieldValue::Int64(i64::MAX), "n").is_ok());
        assert!(int64_value_ok(&FieldValue::Int64(i64::MIN), "n").is_ok());
        assert!(int64_value_ok(&FieldValue::Number(5.0), "n").is_ok());
        assert!(int64_value_ok(&FieldValue::Number(9007199254740992.0), "n").is_ok());
        assert!(int64_value_ok(&FieldValue::Number(-9007199254740992.0), "n").is_ok());
    }

    #[test]
    fn int64_field_spec_builds_an_index() {
        let spec = FieldSpec {
            field_type: FieldType::Int64,
            analyzer: None,
            multi: None,
            dim: None,
            metric: None,
            backend: None,
            quantize: None,
            precision: None,
            scale: None,
            facetable: false,
        };
        let fi = FieldIndex::from_spec(&spec).expect("an int64 field builds an index");
        assert!(matches!(fi, FieldIndex::Int64(_)));
    }

    #[test]
    fn int64_field_refuses_other_values() {
        let refused = [
            FieldValue::Number(1.5),
            // Negative control: an integral number past 2^53 must fail only on the bound.
            FieldValue::Number(9007199254740994.0),
            FieldValue::Number(f64::NAN),
            FieldValue::Number(f64::INFINITY),
            FieldValue::String("1".into()),
            FieldValue::StringList(vec!["1".into()]),
            FieldValue::Vector(vec![1.0]),
            FieldValue::Bool(true),
        ];
        for value in &refused {
            let err = int64_value_ok(value, "n").expect_err("value must be refused");
            assert!(
                matches!(
                    err.downcast_ref::<StorageError>(),
                    Some(StorageError::TypeMismatch {
                        expected: FieldType::Int64,
                        ..
                    })
                ),
                "wrong error for {value:?}: {err}"
            );
        }
    }

    #[test]
    fn number_field_accepts_int64() {
        let fi = FieldIndex::Number(NumberIndex::default());
        assert!(validate_value(&fi, &FieldValue::Int64(7), "count").is_ok());
        assert!(validate_value(&fi, &FieldValue::Int64(i64::MAX), "count").is_ok());
    }

    #[test]
    fn validate_value_accepts_integers_on_an_int64_field() {
        let spec = FieldSpec {
            field_type: FieldType::Int64,
            analyzer: None,
            multi: None,
            dim: None,
            metric: None,
            backend: None,
            quantize: None,
            precision: None,
            scale: None,
            facetable: false,
        };
        let fi = FieldIndex::from_spec(&spec).expect("an int64 field builds an index");
        for ok in [
            FieldValue::Int64(i64::MIN),
            FieldValue::Int64(i64::MAX),
            FieldValue::Number(5.0),
        ] {
            assert!(validate_value(&fi, &ok, "n").is_ok(), "{ok:?} must pass");
        }
        for refused in [
            FieldValue::Number(1.5),
            // Negative control: an integral number past 2^53 fails only on the bound.
            FieldValue::Number(9007199254740994.0),
            FieldValue::String("1".into()),
        ] {
            let err = validate_value(&fi, &refused, "n").expect_err("value must be refused");
            assert!(
                matches!(
                    err.downcast_ref::<StorageError>(),
                    Some(StorageError::TypeMismatch {
                        expected: FieldType::Int64,
                        ..
                    })
                ),
                "wrong error for {refused:?}: {err}"
            );
        }
    }
}

#[cfg(test)]
mod boolean_tests {
    use super::*;
    use crate::index::domain::keyword_index::KeywordIndex;
    use crate::index::domain::number_index::NumberIndex;

    fn bool_field() -> FieldSpec {
        FieldSpec {
            field_type: FieldType::Boolean,
            analyzer: None,
            multi: None,
            dim: None,
            metric: None,
            backend: None,
            quantize: None,
            precision: None,
            scale: None,
            facetable: false,
        }
    }

    #[test]
    fn boolean_accepts_true() {
        assert!(validate_boolean_value(&FieldValue::Bool(true), "flag").is_ok());
    }

    #[test]
    fn boolean_accepts_false() {
        assert!(validate_boolean_value(&FieldValue::Bool(false), "flag").is_ok());
    }

    #[test]
    fn boolean_refuses_the_string_true() {
        let err = validate_boolean_value(&FieldValue::String("true".into()), "flag")
            .expect_err("a string is refused");
        // `expected` is printed with Debug (`Boolean`), so compare lowercased.
        let msg = err.to_string().to_lowercase();
        assert!(msg.contains("boolean"), "{msg}");
        assert!(msg.contains("string"), "{msg}");
    }

    #[test]
    fn boolean_refuses_the_number_zero() {
        let err = validate_boolean_value(&FieldValue::Number(0.0), "flag")
            .expect_err("a number is refused");
        assert!(err.to_string().contains("number"));
    }

    #[test]
    fn boolean_refuses_the_number_one() {
        let err = validate_boolean_value(&FieldValue::Number(1.0), "flag")
            .expect_err("a number is refused");
        assert!(err.to_string().contains("number"));
    }

    #[test]
    fn boolean_refuses_null() {
        // `null` decodes to `FieldValue::Null` (a missing value) and a boolean
        // field refuses it like any other non-boolean value.
        let v: FieldValue = serde_json::from_str("null").unwrap();
        assert!(matches!(v, FieldValue::Null));
        let err = validate_boolean_value(&v, "flag").expect_err("null is refused on a boolean");
        assert!(err.to_string().contains("null"), "{err}");
    }

    #[test]
    fn bool_value_is_refused_on_a_keyword_field() {
        let fi = FieldIndex::Keyword(KeywordIndex::default());
        let err = validate_value(&fi, &FieldValue::Bool(true), "tag")
            .expect_err("a bool is refused on keyword");
        let msg = err.to_string().to_lowercase();
        assert!(msg.contains("boolean"), "{msg}");
        assert!(msg.contains("keyword"), "{msg}");
    }

    #[test]
    fn bool_value_is_refused_on_a_number_field() {
        let fi = FieldIndex::Number(NumberIndex::default());
        assert!(validate_value(&fi, &FieldValue::Bool(false), "count").is_err());
    }

    #[test]
    fn boolean_field_spec_builds_an_index() {
        let fi = FieldIndex::from_spec(&bool_field()).expect("a boolean field builds an index");
        assert!(matches!(fi, FieldIndex::Boolean(_)));
    }
}

#[cfg(test)]
mod decimal_value_tests {
    use super::*;
    use crate::index::domain::decimal::DecimalError;

    fn decimal_field() -> FieldIndex {
        let spec = FieldSpec {
            field_type: FieldType::Decimal,
            analyzer: None,
            multi: None,
            dim: None,
            metric: None,
            backend: None,
            quantize: None,
            precision: Some(10),
            scale: Some(2),
            facetable: false,
        };
        FieldIndex::from_spec(&spec).expect("a decimal(10,2) field builds an index")
    }

    #[test]
    fn decimal_field_accepts_a_canonical_string_within_precision_and_scale() {
        let fi = decimal_field();
        for text in ["12.34", "-0.5", "99999999.99", "0"] {
            assert!(
                validate_value(&fi, &FieldValue::String(text.into()), "price").is_ok(),
                "{text} must be accepted"
            );
        }
    }

    #[test]
    fn decimal_field_refuses_a_number_an_integer_and_over_precision() {
        let fi = decimal_field();
        let refused = [
            (FieldValue::Number(1.5), DecimalError::NotAString("number")),
            (FieldValue::Int64(7), DecimalError::NotAString("integer")),
            (
                FieldValue::String("123456789.12".into()),
                DecimalError::PrecisionOverflow {
                    value: "123456789.12".into(),
                    precision: 10,
                },
            ),
            (
                FieldValue::String("1.234".into()),
                DecimalError::TooManyFractionDigits {
                    value: "1.234".into(),
                    scale: 2,
                },
            ),
        ];
        for (value, expected) in &refused {
            let err = validate_value(&fi, value, "price").expect_err("value must be refused");
            assert_eq!(
                err.downcast_ref::<DecimalError>(),
                Some(expected),
                "wrong error for {value:?}: {err}"
            );
        }
    }
}

#[cfg(test)]
mod number_list_tests {
    use super::*;
    use crate::index::domain::number_index::NumberIndex;
    use crate::shared_kernel::types::schema::VectorMetric;

    fn vector_field() -> FieldIndex {
        let spec = FieldSpec {
            field_type: FieldType::Vector,
            analyzer: None,
            multi: None,
            dim: Some(3),
            metric: Some(VectorMetric::Cosine),
            backend: None,
            quantize: None,
            precision: None,
            scale: None,
            facetable: false,
        };
        FieldIndex::from_spec(&spec).unwrap()
    }

    #[test]
    fn vector_field_accepts_a_number_list() {
        let fi = vector_field();
        assert!(validate_value(&fi, &FieldValue::NumberList(vec![0.5, 0.25, 0.125]), "v").is_ok());
        assert!(validate_value(&fi, &FieldValue::NumberList(vec![0.5, 0.25]), "v").is_err());
    }

    #[test]
    fn value_kind_names_a_number_list() {
        assert_eq!(value_kind(&FieldValue::NumberList(vec![1.0])), "f32[]");
        assert_eq!(value_kind(&FieldValue::Vector(vec![1.0])), "f32[]");
        assert_ne!(
            value_kind(&FieldValue::NumberList(vec![1.0])),
            value_kind(&FieldValue::Number(1.0))
        );
    }

    #[test]
    fn number_field_refuses_a_number_list_as_f32_array() {
        let fi = FieldIndex::Number(NumberIndex::default());
        let err = validate_value(&fi, &FieldValue::NumberList(vec![1.0]), "n")
            .expect_err("a number list is not a number");
        assert!(err.to_string().contains("f32[]"), "{err}");
    }
}
