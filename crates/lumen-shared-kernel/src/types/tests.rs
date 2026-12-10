use crate::types::document::FieldValue;
use crate::types::query::{MatchOp, MatchQuery, QueryNode, SortSpec};
use crate::types::schema::{
    Analyzer, FieldCapabilities, FieldSpec, FieldType, VectorBackend, VectorMetric, VectorQuantize,
};
use crate::types::search::{BatchSearchItem, SearchRequest, TrackTotal};

fn fs(t: FieldType) -> FieldSpec {
    FieldSpec {
        field_type: t,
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
fn keyword_multi_stays_keyword() {
    let spec = FieldSpec {
        multi: Some(true),
        ..fs(FieldType::Keyword)
    }
    .normalize();
    assert_eq!(spec.field_type, FieldType::Keyword);
    assert_eq!(spec.multi, Some(true));
    assert_eq!(spec.storage_type(), FieldType::Set);
}

#[test]
fn field_spec_text_gets_default_analyzer() {
    let spec = fs(FieldType::Text).normalize();
    assert_eq!(spec.analyzer, Some(Analyzer::WhitespaceLower));
}

#[test]
fn field_spec_vector_defaults_backend_to_hnsw_cpu() {
    let spec = FieldSpec {
        dim: Some(128),
        metric: Some(VectorMetric::Cosine),
        ..fs(FieldType::Vector)
    }
    .normalize();
    assert_eq!(spec.backend, Some(VectorBackend::HnswCpu));
}

#[test]
fn field_spec_vector_spec_wire_round_trip() {
    let j = r#"{"type":"vector","dim":768,"metric":"cosine","backend":"hnsw-cpu","quantize":"sq"}"#;
    let s: FieldSpec = serde_json::from_str(j).unwrap();
    assert!(matches!(s.field_type, FieldType::Vector));
    let vs = s.vector_spec().unwrap().unwrap();
    assert_eq!(vs.dim, 768);
    assert!(matches!(vs.metric, VectorMetric::Cosine));
    assert!(matches!(vs.backend, VectorBackend::HnswCpu));
    assert!(matches!(vs.quantize, Some(VectorQuantize::Sq)));
}

#[test]
fn field_spec_vector_missing_dim_rejected() {
    let bad = FieldSpec {
        metric: Some(VectorMetric::L2),
        ..fs(FieldType::Vector)
    };
    assert!(bad.vector_spec().is_err());
}

#[test]
fn vector_value_round_trip_as_float_array() {
    let v: FieldValue = serde_json::from_str("[0.1, 0.2, 0.3]").unwrap();
    match v {
        FieldValue::NumberList(xs) => {
            assert_eq!(xs, vec![0.1f64, 0.2, 0.3]);
        }
        _ => panic!("expected NumberList, got {v:?}"),
    }
}

#[test]
fn query_node_knn_round_trip() {
    let j = r#"{"knn":{"field":"e","vector":[0.1,0.2,0.3],"k":5}}"#;
    let q: QueryNode = serde_json::from_str(j).unwrap();
    match q {
        QueryNode::Knn(k) => {
            assert_eq!(k.field, "e");
            assert_eq!(k.k, 5);
            assert_eq!(k.vector.len(), 3);
        }
        _ => panic!("expected Knn, got {q:?}"),
    }
}

#[test]
fn query_node_match_serializes_externally_tagged() {
    let q = QueryNode::Match(MatchQuery {
        field: "bio".into(),
        text: "rust".into(),
        op: MatchOp::And,
    });
    let j = serde_json::to_string(&q).unwrap();
    assert!(j.contains("\"match\""), "got: {j}");
    assert!(j.contains("\"field\":\"bio\""));
}

#[test]
fn query_node_and_round_trip() {
    let j = r#"{"and":[{"term":{"field":"tags","value":"rust"}},{"range":{"field":"age","gte":25,"lt":40}}]}"#;
    let q: QueryNode = serde_json::from_str(j).unwrap();
    match q {
        QueryNode::And(ref children) => assert_eq!(children.len(), 2),
        _ => panic!("expected And, got {q:?}"),
    }
}

#[test]
fn field_value_polymorphic() {
    let s: FieldValue = serde_json::from_str(r#""hello""#).unwrap();
    assert!(matches!(s, FieldValue::String(_)));
    let n: FieldValue = serde_json::from_str("42").unwrap();
    assert!(matches!(n, FieldValue::Number(_)));
    let l: FieldValue = serde_json::from_str(r#"["a","b"]"#).unwrap();
    assert!(matches!(l, FieldValue::StringList(_)));
}

#[test]
fn integer_at_or_below_2_pow_53_stays_number() {
    for text in ["9007199254740992", "-9007199254740992", "42"] {
        let v: FieldValue = serde_json::from_str(text).unwrap();
        assert!(
            matches!(v, FieldValue::Number(_)),
            "{text} must stay Number"
        );
    }
    let v: FieldValue = serde_json::from_str("9007199254740992").unwrap();
    assert!(matches!(v, FieldValue::Number(x) if x == 9007199254740992.0));
}

#[test]
fn integer_above_2_pow_53_decodes_to_int64() {
    let v: FieldValue = serde_json::from_str("9007199254740993").unwrap();
    assert!(matches!(v, FieldValue::Int64(9007199254740993)));
    let v: FieldValue = serde_json::from_str("-9007199254740993").unwrap();
    assert!(matches!(v, FieldValue::Int64(-9007199254740993)));
}

#[test]
fn int64_boundaries_decode_exactly() {
    let v: FieldValue = serde_json::from_str("9223372036854775807").unwrap();
    assert!(matches!(v, FieldValue::Int64(i64::MAX)));
    let v: FieldValue = serde_json::from_str("-9223372036854775808").unwrap();
    assert!(matches!(v, FieldValue::Int64(i64::MIN)));
}

/// Desk decision A (faberline/aw#556): an integer outside the i64 range stays
/// `Number` (lossy, as today). It is not refused and it is not `Int64`.
#[test]
fn integer_outside_i64_stays_number() {
    for text in ["9223372036854775808", "-9223372036854775809"] {
        let v: FieldValue =
            serde_json::from_str(text).unwrap_or_else(|e| panic!("{text}: unexpected error {e}"));
        assert!(
            matches!(v, FieldValue::Number(_)),
            "{text}: expected Number, got another variant"
        );
    }
}

#[test]
fn fraction_stays_number() {
    for text in ["1.5", "9007199254740993.0"] {
        let v: FieldValue = serde_json::from_str(text).unwrap();
        assert!(
            matches!(v, FieldValue::Number(_)),
            "{text} must stay Number"
        );
    }
}

#[test]
fn int64_serializes_as_plain_integer() {
    assert_eq!(
        serde_json::to_string(&FieldValue::Int64(i64::MAX)).unwrap(),
        "9223372036854775807"
    );
}

#[test]
fn field_value_arrays_decode_as_before() {
    let v: FieldValue = serde_json::from_str("[1,2]").unwrap();
    assert!(matches!(&v, FieldValue::NumberList(x) if x == &[1.0f64, 2.0]));
    let v: FieldValue = serde_json::from_str("[]").unwrap();
    assert!(matches!(&v, FieldValue::Vector(x) if x.is_empty()));
    let v: FieldValue = serde_json::from_str(r#"["a"]"#).unwrap();
    assert!(matches!(&v, FieldValue::StringList(x) if x == &["a".to_string()]));
    assert!(serde_json::from_str::<FieldValue>(r#"[1,"a"]"#).is_err());
}

#[test]
fn int64_field_type_parses_and_has_capabilities() {
    assert_eq!(
        serde_json::from_str::<FieldType>("\"int64\"").expect("int64 parses"),
        FieldType::Int64
    );
    assert!(FieldType::ALL.contains(&FieldType::Int64));
    let caps = FieldType::Int64.capabilities();
    assert!(caps.exact && caps.range && caps.sort);
    assert!(!caps.bm25);
    assert!(!caps.prefix);
    assert!(!caps.set_membership);
    assert!(!caps.vector_search);
    assert!(!caps.hamming);
}

#[test]
fn decimal_field_spec_round_trips() {
    let spec: FieldSpec =
        serde_json::from_str(r#"{"type":"decimal","precision":10,"scale":2}"#).unwrap();
    assert_eq!(spec.field_type, FieldType::Decimal);
    assert_eq!(spec.precision, Some(10));
    assert_eq!(spec.scale, Some(2));
    assert_eq!(
        serde_json::to_value(&spec).unwrap(),
        serde_json::json!({"type":"decimal","precision":10,"scale":2})
    );
}

#[test]
fn precision_and_scale_are_omitted_when_absent() {
    let spec: FieldSpec = serde_json::from_str(r#"{"type":"keyword"}"#).unwrap();
    let value = serde_json::to_value(&spec).unwrap();
    assert!(value.get("precision").is_none(), "{value}");
    assert!(value.get("scale").is_none(), "{value}");
}

#[test]
fn decimal_capabilities() {
    assert!(FieldType::ALL.contains(&FieldType::Decimal));
    let caps = FieldType::Decimal.capabilities();
    assert!(caps.exact && caps.range && caps.sort);
    assert!(!caps.bm25);
    assert!(!caps.prefix);
    assert!(!caps.set_membership);
    assert!(!caps.vector_search);
    assert!(!caps.hamming);
}

#[test]
fn unknown_field_type_name_is_refused() {
    assert!(serde_json::from_str::<FieldType>("\"int65\"").is_err());
}

#[test]
fn number_capabilities_are_unchanged() {
    assert_eq!(
        FieldType::Number.capabilities(),
        FieldCapabilities {
            bm25: false,
            exact: true,
            prefix: false,
            range: true,
            sort: true,
            set_membership: false,
            vector_search: false,
            hamming: false,
        }
    );
}

#[test]
fn facetable_defaults_to_false_and_is_omitted_on_the_wire() {
    let spec: FieldSpec = serde_json::from_str(r#"{"type":"keyword"}"#).unwrap();
    assert!(!spec.facetable);
    let wire = serde_json::to_string(&spec).unwrap();
    assert!(!wire.contains("facetable"), "wire form changed: {wire}");
}

#[test]
fn facetable_true_round_trips() {
    let spec: FieldSpec = serde_json::from_str(r#"{"type":"keyword","facetable":true}"#).unwrap();
    assert!(spec.facetable);
    let value = serde_json::to_value(&spec).unwrap();
    assert_eq!(value["facetable"], serde_json::json!(true));
    let back: FieldSpec = serde_json::from_value(value).unwrap();
    assert_eq!(back, spec);
}

#[test]
fn float64_parses_as_number() {
    let spec: FieldSpec = serde_json::from_str(r#"{"type":"float64"}"#).unwrap();
    assert_eq!(spec.field_type, FieldType::Number);
    let value = serde_json::to_value(spec.field_type).unwrap();
    assert_eq!(value, serde_json::json!("number"));
    let caps = FieldType::Number.capabilities();
    assert!(caps.exact && caps.range && caps.sort);
    assert!(!caps.set_membership && !caps.prefix && !caps.bm25);
}

#[test]
fn number_type_still_parses() {
    let spec: FieldSpec = serde_json::from_str(r#"{"type":"number"}"#).unwrap();
    assert_eq!(spec.field_type, FieldType::Number);
}

#[test]
fn float65_is_refused() {
    let parsed = serde_json::from_str::<FieldSpec>(r#"{"type":"float65"}"#);
    assert!(parsed.is_err());
}

#[test]
fn field_value_is_missing_for_empty_lists_only() {
    use crate::types::document::FieldValue;
    assert!(FieldValue::Vector(vec![]).is_missing());
    assert!(FieldValue::StringList(vec![]).is_missing());
    assert!(!FieldValue::Vector(vec![1.0]).is_missing());
    assert!(!FieldValue::StringList(vec!["a".to_string()]).is_missing());
    assert!(!FieldValue::String(String::new()).is_missing());
    assert!(!FieldValue::Number(0.0).is_missing());
}

#[test]
fn boolean_field_type_parses_and_is_exact_only() {
    assert_eq!(
        serde_json::from_str::<FieldType>("\"boolean\"").expect("boolean parses"),
        FieldType::Boolean
    );
    assert!(FieldType::ALL.contains(&FieldType::Boolean));
    assert_eq!(FieldType::ALL.len(), 11);
    assert_eq!(
        FieldType::Boolean.capabilities(),
        FieldCapabilities {
            bm25: false,
            exact: true,
            prefix: false,
            range: false,
            sort: false,
            set_membership: false,
            vector_search: false,
            hamming: false,
        }
    );
}

#[test]
fn unknown_field_type_name_is_still_refused_next_to_boolean() {
    assert!(serde_json::from_str::<FieldType>("\"booleans\"").is_err());
    assert!(serde_json::from_str::<FieldType>("\"bool\"").is_err());
}

#[test]
fn field_spec_storage_type_follows_keyword_multi() {
    assert_eq!(
        FieldSpec {
            multi: Some(true),
            ..fs(FieldType::Keyword)
        }
        .storage_type(),
        FieldType::Set
    );
    assert_eq!(fs(FieldType::Keyword).storage_type(), FieldType::Keyword);
    assert_eq!(
        FieldSpec {
            multi: Some(false),
            ..fs(FieldType::Keyword)
        }
        .storage_type(),
        FieldType::Keyword
    );
    assert_eq!(fs(FieldType::Text).storage_type(), FieldType::Text);
    assert_eq!(fs(FieldType::Number).storage_type(), FieldType::Number);
    assert_eq!(fs(FieldType::Set).storage_type(), FieldType::Set);
    assert_eq!(fs(FieldType::Vector).storage_type(), FieldType::Vector);
    assert_eq!(fs(FieldType::Hash).storage_type(), FieldType::Hash);
    assert_eq!(
        FieldSpec {
            multi: Some(true),
            ..fs(FieldType::Number)
        }
        .storage_type(),
        FieldType::Number
    );
}

#[test]
fn date_field_type_parses_with_exact_range_and_sort() {
    assert_eq!(
        serde_json::from_str::<FieldType>("\"date\"").expect("date parses"),
        FieldType::Date
    );
    assert!(FieldType::ALL.contains(&FieldType::Date));
    assert_eq!(FieldType::ALL.len(), 11);
    assert_eq!(
        FieldType::Date.capabilities(),
        FieldCapabilities {
            bm25: false,
            exact: true,
            prefix: false,
            range: true,
            sort: true,
            set_membership: false,
            vector_search: false,
            hamming: false,
        }
    );
}

#[test]
fn unknown_field_type_name_is_still_refused_next_to_date() {
    assert!(serde_json::from_str::<FieldType>("\"dates\"").is_err());
    assert!(serde_json::from_str::<FieldType>("\"datetime\"").is_err());
}

#[test]
fn bool_json_decodes_to_field_value_bool() {
    assert!(matches!(
        serde_json::from_str::<FieldValue>("true"),
        Ok(FieldValue::Bool(true))
    ));
    assert!(matches!(
        serde_json::from_str::<FieldValue>("false"),
        Ok(FieldValue::Bool(false))
    ));
    assert!(matches!(
        serde_json::from_str::<FieldValue>(r#""true""#),
        Ok(FieldValue::String(_))
    ));
    assert!(matches!(
        serde_json::from_str::<FieldValue>("1"),
        Ok(FieldValue::Number(_))
    ));
    assert!(matches!(
        serde_json::from_str::<FieldValue>("0"),
        Ok(FieldValue::Number(_))
    ));
    assert!(matches!(
        serde_json::from_str::<FieldValue>("null"),
        Ok(FieldValue::Null)
    ));
    // A bool inside an array stays refused.
    assert!(serde_json::from_str::<FieldValue>("[true]").is_err());
}

#[test]
fn field_value_bool_is_plain_json_on_the_way_out() {
    assert_eq!(
        serde_json::to_string(&FieldValue::Bool(true)).expect("serializes"),
        "true"
    );
}

// ---------------------------------------------------------------------------
// Search request wire strictness (unknown fields are refused)
// ---------------------------------------------------------------------------

fn term_query() -> serde_json::Value {
    serde_json::json!({"term": {"field": "email", "value": "a@x.com"}})
}

#[test]
fn search_request_rejects_an_unknown_top_level_field() {
    let err = serde_json::from_value::<SearchRequest>(
        serde_json::json!({"query": term_query(), "frobnicate": 1}),
    )
    .expect_err("unknown top-level field must be refused");
    assert!(err.to_string().contains("frobnicate"), "{err}");

    let err = serde_json::from_value::<SearchRequest>(
        serde_json::json!({"query": term_query(), "mode": "v2"}),
    )
    .expect_err("unknown top-level field must be refused");
    assert!(err.to_string().contains("mode"), "{err}");
}

#[test]
fn search_request_known_fields_round_trip_unchanged() {
    let input = serde_json::json!({
        "query": term_query(),
        "limit": 7,
        "offset": 3,
        "routing_key": "k",
        "sort": [{"field": "n", "order": "desc", "missing": "last"}],
        "track_total": {"mode": "none"},
        "collapse": "parent_row_id",
        "scoring": term_query(),
        "filter": term_query()
    });
    let parsed: SearchRequest = serde_json::from_value(input.clone()).expect("known fields parse");
    let back = serde_json::to_value(&parsed).expect("serialize");
    assert_eq!(back, input);
}

#[test]
fn search_request_cursor_field_is_known() {
    let parsed: SearchRequest =
        serde_json::from_value(serde_json::json!({"query": term_query(), "cursor": "abc"}))
            .expect("cursor is a known field");
    assert_eq!(parsed.cursor, Some("abc".to_string()));
}

#[test]
fn search_request_minimal_body_keeps_defaults() {
    let parsed: SearchRequest =
        serde_json::from_value(serde_json::json!({"query": term_query()})).expect("minimal body");
    assert_eq!(parsed.limit, 20);
    assert_eq!(parsed.offset, 0);
    assert_eq!(parsed.track_total, TrackTotal::UpTo { limit: 10_000 });
    assert!(parsed.cursor.is_none());
    assert!(parsed.routing_key.is_none());
    assert!(parsed.sort.is_none());
    assert!(parsed.collapse.is_none());
}

#[test]
fn sort_spec_rejects_an_unknown_field() {
    let err =
        serde_json::from_value::<SortSpec>(serde_json::json!({"field": "n", "direction": "up"}))
            .expect_err("unknown sort field must be refused");
    assert!(err.to_string().contains("direction"), "{err}");

    let ok = serde_json::from_value::<SortSpec>(serde_json::json!({"field": "n"}))
        .expect("defaults are kept");
    assert_eq!(ok.field, "n");
}

#[test]
fn search_request_rejects_an_unknown_field_inside_a_sort_entry() {
    let result = serde_json::from_value::<SearchRequest>(
        serde_json::json!({"query": term_query(), "sort": [{"field": "n", "bogus": 1}]}),
    );
    assert!(result.is_err());
}

#[test]
fn batch_search_item_rejects_an_unknown_field() {
    let err = serde_json::from_value::<BatchSearchItem>(
        serde_json::json!({"collection": "users", "query": term_query(), "frobnicate": 1}),
    )
    .expect_err("unknown item field must be refused");
    assert!(err.to_string().contains("frobnicate"), "{err}");
}

#[test]
fn batch_search_item_known_shape_round_trips() {
    let input = serde_json::json!({
        "collection": "users",
        "query": term_query(),
        "limit": 10,
        "offset": 0,
        "routing_key": "k",
        "track_total": {"mode": "none"}
    });
    let item: BatchSearchItem = serde_json::from_value(input.clone()).expect("known shape parses");
    assert_eq!(item.collection, "users");
    assert_eq!(item.request.limit, 10);
    assert_eq!(serde_json::to_value(&item).expect("serialize"), input);
}

#[test]
fn batch_search_item_requires_a_string_collection() {
    let missing =
        serde_json::from_value::<BatchSearchItem>(serde_json::json!({"query": term_query()}))
            .expect_err("collection is required");
    assert!(missing.to_string().contains("collection"), "{missing}");

    let wrong_type = serde_json::from_value::<BatchSearchItem>(
        serde_json::json!({"collection": 5, "query": term_query()}),
    )
    .expect_err("collection must be a string");
    assert!(
        wrong_type.to_string().contains("collection"),
        "{wrong_type}"
    );
}

#[test]
#[ignore]
fn decode_index_body_with_vector_field_timing() {
    use crate::types::document::IndexRequest;
    let items: Vec<serde_json::Value> = (0..1000)
        .map(|n| {
            let vector: Vec<f64> = (0..128).map(|i| i as f64 * 0.001).collect();
            serde_json::json!({"external_id": format!("d{n}"), "field": "v", "value": vector})
        })
        .collect();
    let body = serde_json::json!({ "items": items }).to_string();
    let start = std::time::Instant::now();
    for _ in 0..200 {
        let _: IndexRequest = serde_json::from_str(&body).unwrap();
    }
    let per_body = start.elapsed().as_secs_f64() * 1000.0 / 200.0;
    println!("decode_ms_per_body={per_body:.4}");
}

#[test]
fn number_list_decodes_as_f64_without_rounding() {
    let v: FieldValue = serde_json::from_str("[0.1, 2]").unwrap();
    match &v {
        FieldValue::NumberList(x) => {
            assert_eq!(x, &vec![0.1f64, 2.0]);
            assert_eq!(x[0], 0.1f64);
            assert_ne!(x[0] as f32 as f64, 0.1f64);
        }
        _ => panic!("expected NumberList, got {v:?}"),
    }
}

#[test]
fn number_list_set_ignores_order_and_repeats() {
    let a: FieldValue = serde_json::from_str("[1, 2, 1]").unwrap();
    let b: FieldValue = serde_json::from_str("[2, 1]").unwrap();
    assert_eq!(a.number_list_set(), b.number_list_set());
    assert_eq!(a.number_list_set(), Some(vec![1.0f64, 2.0]));
    let s = FieldValue::String("a".to_string());
    assert_eq!(s.number_list_set(), None);
}

#[test]
fn number_list_rejects_string_and_non_finite() {
    assert!(serde_json::from_str::<FieldValue>(r#"[1, "a"]"#).is_err());
    assert!(serde_json::from_str::<FieldValue>(r#"["a", 1]"#).is_err());
    assert!(serde_json::from_str::<FieldValue>("[1e999]").is_err());
}

#[test]
fn vector_field_value_keeps_its_f32_form() {
    let v: FieldValue = serde_json::from_str("[0.5, 0.25, 0.1]").unwrap();
    match v.vector_form().into_owned() {
        FieldValue::Vector(x) => assert_eq!(x, vec![0.5f32, 0.25, 0.1f32]),
        other => panic!("expected Vector, got {other:?}"),
    }
    let vec_value = FieldValue::Vector(vec![1.0f32]);
    assert!(matches!(
        vec_value.vector_form(),
        std::borrow::Cow::Borrowed(_)
    ));
    let s = FieldValue::String("a".to_string());
    assert!(matches!(s.vector_form(), std::borrow::Cow::Borrowed(_)));
}

#[test]
fn field_value_null_round_trips_json() {
    let v: FieldValue = serde_json::from_str("null").unwrap();
    assert!(matches!(v, FieldValue::Null));
    assert_eq!(serde_json::to_string(&FieldValue::Null).unwrap(), "null");
    assert!(FieldValue::Null.is_missing());
    // Negative control: missing handling does not swallow real values.
    assert!(!FieldValue::Number(0.0).is_missing());
    assert!(!FieldValue::String(String::new()).is_missing());
}

#[test]
fn empty_array_stays_vector_and_is_missing() {
    let v: FieldValue = serde_json::from_str("[]").unwrap();
    assert!(matches!(&v, FieldValue::Vector(x) if x.is_empty()));
    assert!(v.is_missing());
    assert!(FieldValue::NumberList(vec![]).is_missing());
}

#[test]
fn timestamp_field_type_parses_with_exact_range_and_sort() {
    use crate::types::schema::FieldType;
    assert_eq!(
        serde_json::from_str::<FieldType>("\"timestamp\"").expect("timestamp parses"),
        FieldType::Timestamp
    );
    assert_eq!(
        serde_json::to_string(&FieldType::Timestamp).unwrap(),
        "\"timestamp\""
    );
    assert!(FieldType::ALL.contains(&FieldType::Timestamp));
    assert_eq!(FieldType::ALL.len(), 11);
    assert_eq!(
        FieldType::Timestamp.capabilities(),
        FieldType::Date.capabilities()
    );
}

#[test]
fn number_multi_is_kept_as_declared() {
    let spec: FieldSpec = serde_json::from_str(r#"{"type":"number","multi":true}"#).unwrap();
    assert_eq!(spec.field_type, FieldType::Number);
    assert_eq!(spec.multi, Some(true));
    let normalized = spec.clone().normalize();
    assert_eq!(normalized.multi, Some(true));
    assert_eq!(normalized.storage_type(), FieldType::Number);

    let alias: FieldSpec = serde_json::from_str(r#"{"type":"float64","multi":true}"#).unwrap();
    assert_eq!(alias.field_type, FieldType::Number);
    assert_eq!(alias.multi, Some(true));

    let json = serde_json::to_string(&spec).unwrap();
    assert!(
        json.contains(r#""multi":true"#),
        "serialized spec keeps multi: {json}"
    );
}
