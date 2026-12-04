use std::collections::BTreeMap;

use super::validate_schema;
use crate::shared_kernel::types::schema::{FieldSpec, FieldType};

fn decimal(precision: Option<u8>, scale: Option<u8>) -> FieldSpec {
    FieldSpec {
        field_type: FieldType::Decimal,
        analyzer: None,
        multi: None,
        dim: None,
        metric: None,
        backend: None,
        quantize: None,
        precision,
        scale,
        facetable: false,
    }
}

fn schema_with(spec: FieldSpec) -> BTreeMap<String, FieldSpec> {
    BTreeMap::from([("price".to_string(), spec)])
}

#[test]
fn decimal_edges_are_accepted() {
    for (p, s) in [(1, 0), (38, 0), (38, 38), (10, 10), (10, 2)] {
        assert!(
            validate_schema(&schema_with(decimal(Some(p), Some(s)))).is_ok(),
            "decimal({p},{s}) must be accepted"
        );
    }
}

#[test]
fn decimal_precision_zero_is_refused() {
    let err = validate_schema(&schema_with(decimal(Some(0), Some(0))))
        .expect_err("precision 0 is refused");
    let msg = err.to_string();
    assert!(msg.contains("precision"), "{msg}");
    assert!(msg.contains("1 to 38"), "{msg}");
}

#[test]
fn decimal_precision_39_is_refused() {
    let err = validate_schema(&schema_with(decimal(Some(39), Some(0))))
        .expect_err("precision 39 is refused");
    assert!(err.to_string().contains("1 to 38"), "{err}");
}

#[test]
fn decimal_scale_above_precision_is_refused() {
    let err = validate_schema(&schema_with(decimal(Some(5), Some(6))))
        .expect_err("scale above precision is refused");
    assert!(err.to_string().contains("scale"), "{err}");
}

#[test]
fn decimal_without_precision_or_scale_is_refused() {
    let err = validate_schema(&schema_with(decimal(None, Some(2))))
        .expect_err("a decimal without precision is refused");
    assert!(err.to_string().contains("missing `precision`"), "{err}");

    let err = validate_schema(&schema_with(decimal(Some(5), None)))
        .expect_err("a decimal without scale is refused");
    assert!(err.to_string().contains("missing `scale`"), "{err}");
}

#[test]
fn precision_on_a_keyword_field_is_refused() {
    let keyword = FieldSpec {
        field_type: FieldType::Keyword,
        precision: Some(5),
        ..decimal(None, None)
    };
    let err = validate_schema(&schema_with(keyword)).expect_err("precision on keyword is refused");
    assert!(
        err.to_string()
            .contains("does not accept decimal spec keys"),
        "{err}"
    );

    let number = FieldSpec {
        field_type: FieldType::Number,
        scale: Some(1),
        ..decimal(None, None)
    };
    let err = validate_schema(&schema_with(number)).expect_err("scale on number is refused");
    assert!(
        err.to_string()
            .contains("does not accept decimal spec keys"),
        "{err}"
    );
}

#[test]
fn multi_number_schema_is_accepted_by_validate_schema() {
    let spec = FieldSpec {
        field_type: FieldType::Number,
        analyzer: None,
        multi: Some(true),
        dim: None,
        metric: None,
        backend: None,
        quantize: None,
        precision: None,
        scale: None,
        facetable: false,
    };
    assert!(
        validate_schema(&schema_with(spec)).is_ok(),
        "number with multi: true must be accepted by the schema"
    );
}
