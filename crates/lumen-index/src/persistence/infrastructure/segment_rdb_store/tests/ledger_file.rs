//! The idempotency ledger file of a generation: a checkpoint and a background
//! merge keep every unexpired entry and drop only expired ones (#593).

use crate::index::application::engine::Engine;
use crate::ingest::domain::idempotency_ledger::{payload_digest, Begin, IdempotencyLedger};
use crate::persistence::infrastructure::idempotency_ledger_file::{read_ledger_file, LEDGER_FILE};
use crate::persistence::infrastructure::segment_rdb_store::tests::{
    current_generation, index_kw, kw_schema,
};
use crate::persistence::infrastructure::segment_rdb_store::SegmentRdbStore;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const HOUR: Duration = Duration::from_secs(60 * 60);
const NOW: Duration = Duration::from_secs(1_800_000_000);

fn ledger_with(entries: &[(&str, Duration)]) -> IdempotencyLedger {
    let mut ledger = IdempotencyLedger::new();
    for &(key, at) in entries {
        let digest = payload_digest(key.as_bytes());
        assert!(matches!(ledger.begin(key, digest, at), Ok(Begin::First)));
        ledger
            .complete(key, format!("response {key}").into_bytes(), at)
            .unwrap();
    }
    ledger
}

fn holds(ledger: &mut IdempotencyLedger, key: &str, now: Duration) -> bool {
    matches!(
        ledger.begin(key, payload_digest(key.as_bytes()), now),
        Ok(Begin::Replay(_))
    )
}

fn generation_dir(root: &Path, store: &SegmentRdbStore) -> PathBuf {
    root.join(current_generation(store).as_str())
}

fn read_current_ledger(root: &Path, store: &SegmentRdbStore, now: Duration) -> IdempotencyLedger {
    read_ledger_file(&generation_dir(root, store), now)
        .unwrap()
        .expect("the current generation holds a ledger file")
}

#[test]
fn checkpoint_writes_unexpired_ledger_entries() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new());
    engine.create_collection("u", kw_schema()).unwrap();
    index_kw(&engine, "u1", "a@x.com");
    let store = SegmentRdbStore::new(dir.path()).unwrap();
    store
        .set_ledger(ledger_with(&[("k-fresh", NOW), ("k-old", NOW - HOUR * 25)]))
        .unwrap();
    store.set_ledger_clock(move || NOW).unwrap();
    store.save(&engine, 1).unwrap();

    let mut ledger = read_current_ledger(dir.path(), &store, NOW);
    assert_eq!(ledger.len(), 1);
    assert!(holds(&mut ledger, "k-fresh", NOW));
}

#[test]
fn merge_keeps_unexpired_and_drops_expired() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new());
    engine.create_collection("u", kw_schema()).unwrap();
    index_kw(&engine, "base", "base");
    let writer = SegmentRdbStore::new(dir.path()).unwrap();
    writer
        .set_ledger(ledger_with(&[
            ("k-a", NOW - HOUR * 23),
            ("k-b", NOW - HOUR),
        ]))
        .unwrap();
    writer.set_ledger_clock(move || NOW).unwrap();
    writer.save(&engine, 1).unwrap();
    let first = current_generation(&writer);
    drop(writer);

    // A fresh handle holds no ledger of its own, so the merge must carry the
    // file forward from the previous generation.
    let merger = SegmentRdbStore::new(dir.path()).unwrap();
    let test_thread = std::thread::current().id();
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gate = Arc::clone(&released);
    // The checkpoints of rounds 2 to 5 start a merge by itself (needs_merge).
    // The merge worker reads this clock only after the test moved it to
    // NOW + 2 h, so the merge always stages at NOW + 2 h (issue #625).
    // The test thread keeps seeing NOW for its own saves.
    merger
        .set_ledger_clock(move || {
            if std::thread::current().id() == test_thread {
                return NOW;
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            while !gate.load(std::sync::atomic::Ordering::SeqCst) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the test never released the merge clock"
                );
                std::thread::yield_now();
            }
            NOW + HOUR * 2
        })
        .unwrap();
    for round in 2..=5 {
        index_kw(&engine, &format!("doc-{round}"), &format!("v-{round}"));
        merger.save(&engine, round).unwrap();
    }
    // Two hours later k-a is 25 h old (expired) and k-b is 3 h old.
    released.store(true, std::sync::atomic::Ordering::SeqCst);
    merger.request_merge(&engine).unwrap();
    merger.wait_for_merges(Duration::from_secs(10)).unwrap();
    assert_ne!(
        current_generation(&merger).as_str(),
        first.as_str(),
        "a merge must publish a new generation"
    );

    // Read at NOW: k-a (23 h old) is still live there, so its absence proves
    // that the merge dropped it.
    let mut ledger = read_current_ledger(dir.path(), &merger, NOW);
    assert_eq!(ledger.len(), 1);
    assert!(holds(&mut ledger, "k-b", NOW));
}

#[test]
fn checkpoint_without_set_ledger_carries_previous_ledger_forward() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new());
    engine.create_collection("u", kw_schema()).unwrap();
    index_kw(&engine, "u1", "a@x.com");
    let writer = SegmentRdbStore::new(dir.path()).unwrap();
    writer.set_ledger(ledger_with(&[("k-fresh", NOW)])).unwrap();
    writer.set_ledger_clock(move || NOW).unwrap();
    writer.save(&engine, 1).unwrap();
    let first = current_generation(&writer);
    drop(writer);

    let next = SegmentRdbStore::new(dir.path()).unwrap();
    next.set_ledger_clock(move || NOW).unwrap();
    index_kw(&engine, "u2", "b@x.com");
    next.save(&engine, 2).unwrap();
    assert_ne!(current_generation(&next).as_str(), first.as_str());

    let mut ledger = read_current_ledger(dir.path(), &next, NOW);
    assert_eq!(ledger.len(), 1);
    assert!(holds(&mut ledger, "k-fresh", NOW));
}

#[test]
fn generation_without_ledger_file_validates_and_loads() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new());
    engine.create_collection("u", kw_schema()).unwrap();
    index_kw(&engine, "u1", "a@x.com");
    let store = SegmentRdbStore::new(dir.path()).unwrap();
    store.save(&engine, 7).unwrap();
    assert!(!generation_dir(dir.path(), &store)
        .join(LEDGER_FILE)
        .exists());

    let restarted = SegmentRdbStore::new(dir.path()).unwrap();
    assert_eq!(restarted.load_latest().unwrap().unwrap().1, 7);
}

#[test]
fn torn_ledger_in_previous_generation_fails_the_next_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new());
    engine.create_collection("u", kw_schema()).unwrap();
    index_kw(&engine, "u1", "a@x.com");
    let writer = SegmentRdbStore::new(dir.path()).unwrap();
    writer.set_ledger(ledger_with(&[("k-a", NOW)])).unwrap();
    writer.set_ledger_clock(move || NOW).unwrap();
    writer.save(&engine, 1).unwrap();
    let first = current_generation(&writer);
    drop(writer);

    let file = dir.path().join(first.as_str()).join(LEDGER_FILE);
    let bytes = std::fs::read(&file).unwrap();
    std::fs::write(&file, &bytes[..bytes.len() - 1]).unwrap();

    let next = SegmentRdbStore::new(dir.path()).unwrap();
    next.set_ledger_clock(move || NOW).unwrap();
    index_kw(&engine, "u2", "b@x.com");
    let error = next
        .save(&engine, 2)
        .expect_err("a torn ledger must fail the checkpoint");
    assert!(
        format!("{error:#}").contains("idempotency ledger"),
        "unexpected error: {error:#}"
    );
    assert_eq!(current_generation(&next).as_str(), first.as_str());
}
