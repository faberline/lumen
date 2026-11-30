use crate::index::application::apply::committed_index_plan::tests::{
    encode, item, planned, scalar_view, View,
};
use crate::index::application::apply::committed_index_plan::BusinessError;
use crate::shared_kernel::types::document::FieldValue;
use crate::shared_kernel::types::schema::FieldType;

fn typed_view() -> View {
    let mut view = scalar_view();
    view.fields.insert("body".into(), FieldType::Text);
    view.fields.insert("h".into(), FieldType::Hash);
    view.ids.insert("id".into(), 2);
    view
}

fn empty_list_is_a_no_op(field: &str) {
    let plan = planned(
        &encode(
            vec![item("id", field, FieldValue::StringList(vec![]), None)],
            None,
        ),
        &typed_view(),
    );
    assert!(plan.actions.is_empty());
    assert_eq!(plan.applied, 0);
    assert!(plan.business_error.is_none());
    assert!(plan.winners.is_empty());
}

#[test]
fn empty_list_on_keyword_is_a_no_op() {
    empty_list_is_a_no_op("kw");
}

#[test]
fn empty_list_on_number_is_a_no_op() {
    empty_list_is_a_no_op("n");
}

#[test]
fn empty_list_on_set_is_a_no_op() {
    empty_list_is_a_no_op("tags");
}

#[test]
fn empty_list_on_text_is_a_no_op() {
    empty_list_is_a_no_op("body");
}

#[test]
fn empty_list_on_hash_is_a_no_op() {
    empty_list_is_a_no_op("h");
}

#[test]
fn non_empty_values_still_produce_an_apply_action_on_all_five_types() {
    let plan = planned(
        &encode(
            vec![
                item("id", "kw", FieldValue::String("v".into()), None),
                item("id", "n", FieldValue::Number(1.0), None),
                item("id", "tags", FieldValue::StringList(vec!["a".into()]), None),
                item("id", "body", FieldValue::String("some text".into()), None),
                item("id", "h", FieldValue::String("7".into()), None),
            ],
            None,
        ),
        &typed_view(),
    );
    assert!(plan.business_error.is_none());
    assert_eq!(plan.applied, 5);
}

#[test]
fn empty_vector_on_a_vector_field_still_fails_the_dimension_check() {
    let mut view = typed_view();
    view.fields.insert("vec".into(), FieldType::Vector);
    view.vector_dimensions.insert("vec".into(), 2);
    let plan = planned(
        &encode(
            vec![item("id", "vec", FieldValue::Vector(vec![]), None)],
            None,
        ),
        &view,
    );
    assert!(matches!(
        plan.business_error,
        Some(BusinessError::InvalidVectorDimension { got: 0, .. })
    ));
}

#[test]
fn stale_version_is_skipped_before_the_missing_check() {
    let mut view = typed_view();
    view.versions.insert((2, "kw".into()), 9);
    let plan = planned(
        &encode(
            vec![
                item("id", "kw", FieldValue::StringList(vec![]), Some(5)),
                item("id", "kw", FieldValue::String("fresh".into()), Some(10)),
            ],
            None,
        ),
        &view,
    );
    assert!(plan.business_error.is_none());
    assert_eq!(plan.applied, 1);
}
