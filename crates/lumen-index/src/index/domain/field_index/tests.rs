//! A scalar field index reads its live overlay over its sealed segment: a
//! number's replacement, then its delete, and a middle document's keyword, set
//! and hash overlays, which a sparse higher delta must not hide.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::index::domain::hash_index::HashIndex;
use crate::index::domain::keyword_index::KeywordIndex;
use crate::index::domain::number_index::NumberIndex;
use crate::index::domain::set_index::SetIndex;
use crate::index::domain::sortable_f64::SortableF64;
use crate::storage::infrastructure::composed_segment::ComposedSegmentReader;

#[test]
fn sealed_number_reads_replacement_overlay_and_then_delete() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("number.lseg");
    crate::storage::infrastructure::segment::number_writer::write_number_segment(
        &path,
        1,
        &[Some(1.0)],
    )
    .unwrap();
    let mut number = NumberIndex {
        segment: Some(Arc::new(ComposedSegmentReader::from_base(Arc::new(
            crate::storage::infrastructure::segment::SegmentReader::open(&path).unwrap(),
        )))),
        ..Default::default()
    };
    number.tombstones.insert(0);
    number.forward.insert(0, SortableF64::new(2.0).unwrap());
    assert_eq!(number.live_number_at(0).map(|v| v.to_f64()), Some(2.0));
    number.forward.remove(&0);
    assert_eq!(number.live_number_at(0), None);
}

#[test]
fn sparse_high_delta_does_not_hide_middle_live_scalar_overlays() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("base.lseg");
    let delta = dir.path().join("delta.lseg");

    crate::storage::infrastructure::segment::keyword_writer::write_keyword_segment(
        &base,
        1,
        &[Some("base")],
        &BTreeMap::new(),
    )
    .unwrap();
    crate::storage::infrastructure::segment::keyword_writer::write_keyword_segment(
        &delta,
        1,
        &[Some("delta")],
        &BTreeMap::new(),
    )
    .unwrap();
    let keyword_view = ComposedSegmentReader::from_base(Arc::new(
        crate::storage::infrastructure::segment::SegmentReader::open(&base).unwrap(),
    ))
    .with_delta(
        Arc::new(crate::storage::infrastructure::segment::SegmentReader::open(&delta).unwrap()),
        vec![100],
    )
    .unwrap();
    let mut keyword = KeywordIndex {
        segment: Some(Arc::new(keyword_view)),
        ..Default::default()
    };
    keyword.forward.insert(2, "middle".into());
    assert_eq!(keyword.keyword_at(2).as_deref(), Some("middle"));

    let base_set = ["base".to_string()];
    crate::storage::infrastructure::segment::set_writer::write_set_segment(
        &base,
        1,
        &[Some(base_set.as_slice())],
        &BTreeMap::new(),
    )
    .unwrap();
    let delta_set = ["delta".to_string()];
    crate::storage::infrastructure::segment::set_writer::write_set_segment(
        &delta,
        1,
        &[Some(delta_set.as_slice())],
        &BTreeMap::new(),
    )
    .unwrap();
    let set_view = ComposedSegmentReader::from_base(Arc::new(
        crate::storage::infrastructure::segment::SegmentReader::open(&base).unwrap(),
    ))
    .with_delta(
        Arc::new(crate::storage::infrastructure::segment::SegmentReader::open(&delta).unwrap()),
        vec![100],
    )
    .unwrap();
    let mut set = SetIndex {
        segment: Some(Arc::new(set_view)),
        ..Default::default()
    };
    set.forward
        .insert(2, ["middle".to_string()].into_iter().collect());
    assert!(set.set_contains(2, "middle"));
    assert_eq!(
        set.set_members(2),
        Some(["middle".to_string()].into_iter().collect())
    );

    crate::storage::infrastructure::segment::hash_writer::write_hash_segment(&base, 1, &[Some(1)])
        .unwrap();
    crate::storage::infrastructure::segment::hash_writer::write_hash_segment(&delta, 1, &[Some(3)])
        .unwrap();
    let hash_view = ComposedSegmentReader::from_base(Arc::new(
        crate::storage::infrastructure::segment::SegmentReader::open(&base).unwrap(),
    ))
    .with_delta(
        Arc::new(crate::storage::infrastructure::segment::SegmentReader::open(&delta).unwrap()),
        vec![100],
    )
    .unwrap();
    let mut hash = HashIndex {
        segment: Some(Arc::new(hash_view)),
        ..Default::default()
    };
    hash.forward.insert(2, 2);
    assert_eq!(hash.hash_at(2), Some(2));
}

fn int64_spec() -> crate::shared_kernel::types::schema::FieldSpec {
    crate::shared_kernel::types::schema::FieldSpec {
        field_type: crate::shared_kernel::types::schema::FieldType::Int64,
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
fn int64_spec_builds_an_int64_index() {
    let fi = super::FieldIndex::from_spec(&int64_spec()).expect("an int64 field builds an index");
    assert!(matches!(fi, super::FieldIndex::Int64(_)));
    assert_eq!(
        fi.field_type(),
        crate::shared_kernel::types::schema::FieldType::Int64
    );
    assert_eq!(fi.bytes(), 0);
}

#[test]
fn int64_open_from_segment_needs_no_file() {
    let dir = tempfile::tempdir().unwrap();
    let fi = super::FieldIndex::open_from_segment(&int64_spec(), dir.path(), "n", None, false)
        .expect("an int64 field opens without a segment file");
    assert!(matches!(fi, super::FieldIndex::Int64(_)));
}

/// 2^53 + 1: not exact in `f64`, so a lossy path would change it.
const V3: i64 = 9_007_199_254_740_993;

#[test]
fn int64_seal_and_snapshot_succeed() {
    let mut fi = super::FieldIndex::from_spec(&int64_spec()).unwrap();
    if let super::FieldIndex::Int64(i) = &mut fi {
        i.insert(1, i64::MAX);
    }
    let dir = tempfile::tempdir().unwrap();

    fi.write_segment_borrowed("n", dir.path(), 2, 1, &|_| true)
        .expect("an int64 segment write succeeds");
    fi.seal_to_segment("n", dir.path(), 2, 1, &|_| true)
        .expect("an int64 seal succeeds");
    assert!(dir.path().join("n.lseg").exists());

    let mut interner = crate::index::domain::interner::Interner::default();
    for name in ["a", "b", "c", "d"] {
        interner.intern(name);
    }
    fi.to_snapshot(&interner, &[1])
        .expect("an int64 snapshot succeeds");
}

/// Seal three exact values, reopen the file, and read the same values back.
#[test]
fn int64_seal_reopens_with_the_same_values() {
    assert!(V3 as f64 as i64 != V3, "the constant must not fit in f64");
    let mut fi = super::FieldIndex::from_spec(&int64_spec()).unwrap();
    if let super::FieldIndex::Int64(i) = &mut fi {
        i.insert(1, i64::MIN);
        i.insert(2, i64::MAX);
        i.insert(3, V3);
    }
    let dir = tempfile::tempdir().unwrap();
    fi.seal_to_segment("n", dir.path(), 4, 1, &|_| true)
        .expect("an int64 seal succeeds");

    let reopened =
        super::FieldIndex::open_from_segment(&int64_spec(), dir.path(), "n", None, false)
            .expect("the sealed int64 field reopens");
    let super::FieldIndex::Int64(i) = reopened else {
        panic!("reopened as an int64 index");
    };
    assert_eq!(i.value_at(0), None);
    assert_eq!(i.value_at(1), Some(i64::MIN));
    assert_eq!(i.value_at(2), Some(i64::MAX));
    assert_eq!(i.value_at(3), Some(V3));
}

/// A doc that is not live at seal time is not written to the file.
#[test]
fn int64_seal_drops_a_dead_doc() {
    let mut fi = super::FieldIndex::from_spec(&int64_spec()).unwrap();
    if let super::FieldIndex::Int64(i) = &mut fi {
        i.insert(1, i64::MIN);
        i.insert(2, i64::MAX);
        i.insert(3, V3);
    }
    let dir = tempfile::tempdir().unwrap();
    fi.seal_to_segment("n", dir.path(), 4, 1, &|id| id != 2)
        .expect("an int64 seal succeeds");

    let reopened =
        super::FieldIndex::open_from_segment(&int64_spec(), dir.path(), "n", None, false)
            .expect("the sealed int64 field reopens");
    let super::FieldIndex::Int64(i) = reopened else {
        panic!("reopened as an int64 index");
    };
    assert_eq!(i.value_at(2), None);
    assert_eq!(i.value_at(1), Some(i64::MIN));
    assert_eq!(i.value_at(3), Some(V3));
}

/// Negative control: a `number` field still seals and reloads as before.
#[test]
fn number_field_seals_and_reloads_as_before() {
    use crate::index::domain::sortable_f64::SortableF64;

    let number_spec = crate::shared_kernel::types::schema::FieldSpec {
        field_type: crate::shared_kernel::types::schema::FieldType::Number,
        ..int64_spec()
    };
    let mut number = NumberIndex::default();
    number.forward.insert(1, SortableF64::new(1.5).unwrap());
    number.forward.insert(2, SortableF64::new(-2.0).unwrap());
    let mut fi = super::FieldIndex::Number(number);
    let dir = tempfile::tempdir().unwrap();
    fi.seal_to_segment("n", dir.path(), 3, 1, &|_| true)
        .expect("a number seal succeeds");

    let reopened = super::FieldIndex::open_from_segment(&number_spec, dir.path(), "n", None, false)
        .expect("the sealed number field reopens");
    let super::FieldIndex::Number(n) = reopened else {
        panic!("reopened as a number index");
    };
    assert_eq!(n.live_number_at(1).map(|v| v.to_f64()), Some(1.5));
    assert_eq!(n.live_number_at(2).map(|v| v.to_f64()), Some(-2.0));
}

/// A collection with an int64 field: its snapshot and seal succeed, its checkpoint
/// still returns the typed "not supported yet" error (the next child inverts it).
#[test]
fn int64_collection_snapshot_and_seal_succeed_and_checkpoint_stays_refused() {
    use crate::index::domain::collection::Collection;
    use crate::shared_kernel::types::schema::FieldType;

    let mut schema = std::collections::BTreeMap::new();
    schema.insert(
        "k".to_owned(),
        crate::shared_kernel::types::schema::FieldSpec {
            field_type: FieldType::Keyword,
            ..int64_spec()
        },
    );
    schema.insert("n".to_owned(), int64_spec());
    let mut collection = Collection::new(schema).expect("a collection with an int64 field");
    if let Some(super::FieldIndex::Int64(i)) = collection.fields.get_mut("n") {
        i.insert(1, 7);
    }

    collection
        .to_snapshot()
        .expect("a collection snapshot with an int64 field succeeds");

    collection.interner.intern("doc");
    let Err(err) = collection.checkpoint_value("n", "doc") else {
        panic!("an int64 checkpoint must stay refused until the next child");
    };
    assert!(err.to_string().contains("not supported yet"), "{err}");

    let dir = tempfile::tempdir().unwrap();
    collection
        .seal_to_segments(dir.path(), 1)
        .expect("a collection seal with an int64 field succeeds");
    assert!(dir.path().join("n.lseg").exists());
}

/// Reads of an int64 index: `holds` per id, and the distinct values held.
#[test]
fn int64_holds_and_counts_distinct_values() {
    let mut fi = super::FieldIndex::from_spec(&int64_spec()).unwrap();
    if let super::FieldIndex::Int64(i) = &mut fi {
        i.insert(1, 5);
        i.insert(2, i64::MIN);
    }
    assert!(fi.holds(1));
    assert!(fi.holds(2));
    assert!(!fi.holds(3));
    assert_eq!(fi.unique_terms(), 2);
}

fn decimal_spec() -> crate::shared_kernel::types::schema::FieldSpec {
    crate::shared_kernel::types::schema::FieldSpec {
        field_type: crate::shared_kernel::types::schema::FieldType::Decimal,
        analyzer: None,
        multi: None,
        dim: None,
        metric: None,
        backend: None,
        quantize: None,
        precision: Some(10),
        scale: Some(2),
        facetable: false,
    }
}

#[test]
fn decimal_spec_builds_a_decimal_index() {
    let fi =
        super::FieldIndex::from_spec(&decimal_spec()).expect("a decimal field builds an index");
    assert!(matches!(
        fi,
        super::FieldIndex::Decimal {
            precision: 10,
            scale: 2,
            ..
        }
    ));
    assert_eq!(
        fi.field_type(),
        crate::shared_kernel::types::schema::FieldType::Decimal
    );
    assert_eq!(fi.bytes(), 0);
}

#[test]
fn decimal_open_from_segment_needs_no_file() {
    let dir = tempfile::tempdir().unwrap();
    let fi =
        super::FieldIndex::open_from_segment(&decimal_spec(), dir.path(), "price", None, false)
            .expect("a decimal field opens without a segment file");
    assert!(matches!(
        fi,
        super::FieldIndex::Decimal {
            precision: 10,
            scale: 2,
            ..
        }
    ));
}

#[test]
fn decimal_seal_checkpoint_and_snapshot_return_a_typed_error() {
    let mut fi = super::FieldIndex::from_spec(&decimal_spec()).unwrap();
    if let super::FieldIndex::Decimal { index, .. } = &mut fi {
        index.insert(1, 100);
    }
    let dir = tempfile::tempdir().unwrap();

    let Err(err) = fi.write_segment_borrowed("price", dir.path(), 2, 1, &|_| true) else {
        panic!("a decimal segment write must be refused");
    };
    assert!(err.to_string().contains("not indexed yet"), "{err}");

    let Err(err) = fi.seal_to_segment("price", dir.path(), 2, 1, &|_| true) else {
        panic!("a decimal seal must be refused");
    };
    assert!(err.to_string().contains("not indexed yet"), "{err}");

    let interner = crate::index::domain::interner::Interner::default();
    let Err(err) = fi.to_snapshot(&interner, &[1]) else {
        panic!("a decimal snapshot must be refused");
    };
    assert!(err.to_string().contains("not indexed yet"), "{err}");

    assert!(
        !dir.path().join("price.lseg").exists(),
        "no decimal file format is written"
    );
}

/// A collection with a decimal field: its snapshot, checkpoint and seal return the typed
/// "not indexed yet" error, and no decimal file is written.
#[test]
fn decimal_collection_seal_and_snapshot_return_a_typed_error() {
    use crate::index::domain::collection::Collection;
    use crate::shared_kernel::types::schema::FieldType;

    let mut schema = std::collections::BTreeMap::new();
    schema.insert(
        "k".to_owned(),
        crate::shared_kernel::types::schema::FieldSpec {
            field_type: FieldType::Keyword,
            ..decimal_spec()
        },
    );
    schema.insert("price".to_owned(), decimal_spec());
    let mut collection = Collection::new(schema).expect("a collection with a decimal field");
    if let Some(super::FieldIndex::Decimal { index, .. }) = collection.fields.get_mut("price") {
        index.insert(1, 700);
    }

    let Err(err) = collection.to_snapshot() else {
        panic!("a collection snapshot with a decimal field must be refused");
    };
    assert!(err.to_string().contains("not indexed yet"), "{err}");

    collection.interner.intern("doc");
    let Err(err) = collection.checkpoint_value("price", "doc") else {
        panic!("a decimal checkpoint must be refused");
    };
    assert!(err.to_string().contains("not indexed yet"), "{err}");

    let dir = tempfile::tempdir().unwrap();
    let Err(err) = collection.seal_to_segments(dir.path(), 1) else {
        panic!("a collection seal with a decimal field must be refused");
    };
    assert!(err.to_string().contains("not indexed yet"), "{err}");
    assert!(
        !dir.path().join("price.lseg").exists(),
        "no decimal file format is written"
    );
}

#[test]
fn boolean_schema_is_accepted_by_validate_schema() {
    use crate::shared_kernel::types::schema::{Analyzer, FieldSpec, FieldType};
    let mut schema = BTreeMap::new();
    schema.insert(
        "flag".to_string(),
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
        },
    );
    crate::index::domain::schema_validation::validate_schema(&schema)
        .expect("a boolean field is a valid schema entry");
    schema.insert(
        "bad".to_string(),
        FieldSpec {
            field_type: FieldType::Boolean,
            analyzer: Some(Analyzer::WhitespaceLower),
            multi: None,
            dim: None,
            metric: None,
            backend: None,
            quantize: None,
            precision: None,
            scale: None,
            facetable: false,
        },
    );
    let err = crate::index::domain::schema_validation::validate_schema(&schema)
        .expect_err("a boolean field with an analyzer is refused");
    assert!(
        err.to_string().contains("does not accept an analyzer"),
        "error should name the analyzer refusal: {err}"
    );
}

fn boolean_spec() -> crate::shared_kernel::types::schema::FieldSpec {
    crate::shared_kernel::types::schema::FieldSpec {
        field_type: crate::shared_kernel::types::schema::FieldType::Boolean,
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
fn boolean_spec_builds_a_boolean_index() {
    let fi =
        super::FieldIndex::from_spec(&boolean_spec()).expect("a boolean field builds an index");
    assert!(matches!(fi, super::FieldIndex::Boolean(_)));
    assert_eq!(
        fi.field_type(),
        crate::shared_kernel::types::schema::FieldType::Boolean
    );
    assert_eq!(fi.bytes(), 0);
}

#[test]
fn boolean_open_from_segment_needs_no_file() {
    let dir = tempfile::tempdir().unwrap();
    let fi = super::FieldIndex::open_from_segment(&boolean_spec(), dir.path(), "flag", None, false)
        .expect("a boolean field opens without a segment file");
    assert!(matches!(fi, super::FieldIndex::Boolean(_)));
}

#[test]
fn boolean_seal_checkpoint_and_snapshot_return_a_typed_error() {
    let mut fi = super::FieldIndex::from_spec(&boolean_spec()).unwrap();
    if let super::FieldIndex::Boolean(b) = &mut fi {
        b.insert(1, true);
    }
    let dir = tempfile::tempdir().unwrap();

    let Err(err) = fi.write_segment_borrowed("flag", dir.path(), 2, 1, &|_| true) else {
        panic!("a boolean segment write must be refused");
    };
    assert!(err.to_string().contains("not supported yet"), "{err}");

    let Err(err) = fi.seal_to_segment("flag", dir.path(), 2, 1, &|_| true) else {
        panic!("a boolean seal must be refused");
    };
    assert!(err.to_string().contains("not supported yet"), "{err}");

    let interner = crate::index::domain::interner::Interner::default();
    let Err(err) = fi.to_snapshot(&interner, &[1]) else {
        panic!("a boolean snapshot must be refused");
    };
    assert!(err.to_string().contains("not supported yet"), "{err}");

    assert!(
        !dir.path().join("flag.lseg").exists(),
        "no boolean file format is written"
    );
}

/// A collection with a boolean field: its snapshot and its seal return the typed
/// "not supported yet" error, and no boolean file is written.
#[test]
fn boolean_collection_seal_and_snapshot_return_a_typed_error() {
    use crate::index::domain::collection::Collection;
    use crate::shared_kernel::types::schema::FieldType;

    let mut schema = std::collections::BTreeMap::new();
    schema.insert(
        "k".to_owned(),
        crate::shared_kernel::types::schema::FieldSpec {
            field_type: FieldType::Keyword,
            ..boolean_spec()
        },
    );
    schema.insert("flag".to_owned(), boolean_spec());
    let mut collection = Collection::new(schema).expect("a collection with a boolean field");
    if let Some(super::FieldIndex::Boolean(b)) = collection.fields.get_mut("flag") {
        b.insert(1, true);
    }

    let Err(err) = collection.to_snapshot() else {
        panic!("a collection snapshot with a boolean field must be refused");
    };
    assert!(err.to_string().contains("not supported yet"), "{err}");

    let dir = tempfile::tempdir().unwrap();
    let Err(err) = collection.seal_to_segments(dir.path(), 1) else {
        panic!("a collection seal with a boolean field must be refused");
    };
    assert!(err.to_string().contains("not supported yet"), "{err}");
    assert!(
        !dir.path().join("flag.lseg").exists(),
        "no boolean file format is written"
    );
}

/// Negative control: the scalar field types still build the variant they built before.
#[test]
fn scalar_field_types_still_build_as_before() {
    use crate::shared_kernel::types::schema::{
        Analyzer, FieldSpec, FieldType, VectorBackend, VectorMetric,
    };
    let base = || FieldSpec {
        field_type: FieldType::Keyword,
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
    let cases = vec![
        (
            FieldSpec {
                field_type: FieldType::Keyword,
                ..base()
            },
            "Keyword",
        ),
        (
            FieldSpec {
                field_type: FieldType::Number,
                ..base()
            },
            "Number",
        ),
        (
            FieldSpec {
                field_type: FieldType::Set,
                ..base()
            },
            "Set",
        ),
        (
            FieldSpec {
                field_type: FieldType::Text,
                analyzer: Some(Analyzer::WhitespaceLower),
                ..base()
            },
            "Text",
        ),
        (
            FieldSpec {
                field_type: FieldType::Hash,
                ..base()
            },
            "Hash",
        ),
        (
            FieldSpec {
                field_type: FieldType::Boolean,
                ..base()
            },
            "Boolean",
        ),
        (
            FieldSpec {
                field_type: FieldType::Vector,
                dim: Some(4),
                metric: Some(VectorMetric::L2),
                backend: Some(VectorBackend::FlatCpu),
                ..base()
            },
            "Vector",
        ),
    ];
    for (spec, name) in cases {
        let fi = super::FieldIndex::from_spec(&spec)
            .unwrap_or_else(|err| panic!("{name} must still build: {err}"));
        assert!(
            format!("{fi:?}").starts_with(name),
            "{name} must build the {name} variant, got {fi:?}"
        );
    }
}

/// Negative control: a keyword + multi spec that skips `normalize` must still
/// build a `Set` index. An old `from_spec` that reads `field_type` builds `Keyword`.
#[test]
fn from_spec_uses_storage_type_for_keyword_multi() {
    use crate::index::domain::field_index::FieldIndex;
    use crate::shared_kernel::types::schema::{FieldSpec, FieldType};

    let spec = FieldSpec {
        field_type: FieldType::Keyword,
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
    let idx = FieldIndex::from_spec(&spec).unwrap();
    assert!(matches!(idx, FieldIndex::Set(_)));

    let plain = FieldSpec {
        multi: None,
        ..spec
    };
    let idx = FieldIndex::from_spec(&plain).unwrap();
    assert!(matches!(idx, FieldIndex::Keyword(_)));
}

#[test]
fn date_schema_is_accepted_by_validate_schema() {
    use crate::shared_kernel::types::schema::{Analyzer, FieldSpec, FieldType};
    let mut schema = BTreeMap::new();
    schema.insert(
        "when".to_string(),
        FieldSpec {
            field_type: FieldType::Date,
            analyzer: None,
            multi: None,
            dim: None,
            metric: None,
            backend: None,
            quantize: None,
            precision: None,
            scale: None,
            facetable: false,
        },
    );
    crate::index::domain::schema_validation::validate_schema(&schema)
        .expect("a date field is a valid schema entry");
    schema.insert(
        "bad".to_string(),
        FieldSpec {
            field_type: FieldType::Date,
            analyzer: Some(Analyzer::WhitespaceLower),
            multi: None,
            dim: None,
            metric: None,
            backend: None,
            quantize: None,
            precision: None,
            scale: None,
            facetable: false,
        },
    );
    let err = crate::index::domain::schema_validation::validate_schema(&schema)
        .expect_err("a date field with an analyzer is refused");
    assert!(
        err.to_string().contains("does not accept an analyzer"),
        "error should name the analyzer refusal: {err}"
    );
}

#[test]
fn date_spec_builds_an_index_of_type_date() {
    let date_spec = crate::shared_kernel::types::schema::FieldSpec {
        field_type: crate::shared_kernel::types::schema::FieldType::Date,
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
    let index = super::FieldIndex::from_spec(&date_spec).expect("a date field can be created");
    assert_eq!(
        index.field_type(),
        crate::shared_kernel::types::schema::FieldType::Date
    );

    // Negative control: a keyword field must stay a keyword field.
    let keyword_spec = crate::shared_kernel::types::schema::FieldSpec {
        field_type: crate::shared_kernel::types::schema::FieldType::Keyword,
        ..date_spec
    };
    let keyword = super::FieldIndex::from_spec(&keyword_spec).expect("a keyword field is created");
    assert_eq!(
        keyword.field_type(),
        crate::shared_kernel::types::schema::FieldType::Keyword
    );
}

fn multi_number_spec() -> crate::shared_kernel::types::schema::FieldSpec {
    crate::shared_kernel::types::schema::FieldSpec {
        field_type: crate::shared_kernel::types::schema::FieldType::Number,
        analyzer: None,
        multi: Some(true),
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
fn multi_number_spec_is_refused_with_not_indexed_yet() {
    let Err(err) = super::FieldIndex::from_spec(&multi_number_spec()) else {
        panic!("number with multi: true must be refused until #404");
    };
    let msg = err.to_string();
    assert!(
        msg.contains("not indexed yet"),
        "error should say not indexed yet: {msg}"
    );
    assert!(msg.contains("multi"), "error should name multi: {msg}");
}

#[test]
fn single_number_spec_still_builds() {
    for multi in [None, Some(false)] {
        let mut spec = multi_number_spec();
        spec.multi = multi;
        let idx = super::FieldIndex::from_spec(&spec)
            .unwrap_or_else(|e| panic!("number with multi {multi:?} must build: {e}"));
        assert!(
            matches!(idx, super::FieldIndex::Number(_)),
            "multi {multi:?} must be Number"
        );
    }
}

#[test]
fn collection_new_refuses_multi_number() {
    let schema = BTreeMap::from([("n".to_string(), multi_number_spec())]);
    let Err(err) = crate::index::domain::collection::Collection::new(schema) else {
        panic!("collection with a multi number field must be refused");
    };
    assert!(
        err.to_string().contains("not indexed yet"),
        "error should say not indexed yet: {err}"
    );
}
