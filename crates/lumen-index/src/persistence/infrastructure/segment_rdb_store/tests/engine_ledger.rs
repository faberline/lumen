//! The engine owns the idempotency ledger: checkpoint writes it, restart reads it (#594).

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

fn generation_dir(root: &Path, store: &SegmentRdbStore) -> PathBuf {
    root.join(current_generation(store).as_str())
}

fn read_current_ledger(root: &Path, store: &SegmentRdbStore, now: Duration) -> IdempotencyLedger {
    read_ledger_file(&generation_dir(root, store), now)
        .unwrap()
        .expect("the current generation holds a ledger file")
}

fn record(engine: &Engine, key: &str, response: &[u8], at: Duration) {
    engine.with_idempotency_ledger(|ledger| {
        assert!(matches!(
            ledger.begin(key, payload_digest(key.as_bytes()), at),
            Ok(Begin::First)
        ));
        ledger.complete(key, response.to_vec(), at).unwrap();
    });
}

#[test]
fn ledger_entry_survives_checkpoint_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new());
    engine.create_collection("u", kw_schema()).unwrap();
    index_kw(&engine, "u1", "a@x.com");
    record(&engine, "k-1", b"response k-1", NOW);
    let store = SegmentRdbStore::new(dir.path()).unwrap();
    store.set_ledger_clock(move || NOW).unwrap();
    store.save(&engine, 1).unwrap();
    drop(store);

    let restarted = SegmentRdbStore::new(dir.path()).unwrap();
    restarted.set_ledger_clock(move || NOW).unwrap();
    let (reopened, seq) = restarted.load_latest().unwrap().unwrap();
    assert_eq!(seq, 1);
    let replay =
        reopened.with_idempotency_ledger(|ledger| ledger.begin("k-1", payload_digest(b"k-1"), NOW));
    match replay {
        Ok(Begin::Replay(bytes)) => assert_eq!(bytes, b"response k-1"),
        _ => panic!("the restarted engine must replay k-1"),
    }
    let mismatch = reopened
        .with_idempotency_ledger(|ledger| ledger.begin("k-1", payload_digest(b"other"), NOW));
    assert!(
        matches!(mismatch, Ok(Begin::Conflict)),
        "the same key with another digest is a conflict (see the begin doc)"
    );
}

#[test]
fn entry_older_than_24_hours_is_gone_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new());
    engine.create_collection("u", kw_schema()).unwrap();
    index_kw(&engine, "u1", "a@x.com");
    record(&engine, "k-keep", b"response k-keep", NOW - HOUR);
    record(&engine, "k-drop", b"response k-drop", NOW - HOUR * 23);
    let store = SegmentRdbStore::new(dir.path()).unwrap();
    store.set_ledger_clock(move || NOW).unwrap();
    store.save(&engine, 1).unwrap();
    drop(store);

    let later = NOW + HOUR * 2;
    let restarted = SegmentRdbStore::new(dir.path()).unwrap();
    restarted.set_ledger_clock(move || later).unwrap();
    let (reopened, _) = restarted.load_latest().unwrap().unwrap();
    let keep = reopened
        .with_idempotency_ledger(|ledger| ledger.begin("k-keep", payload_digest(b"k-keep"), later));
    assert!(matches!(keep, Ok(Begin::Replay(_))), "k-keep is still live");
    let drop_it = reopened
        .with_idempotency_ledger(|ledger| ledger.begin("k-drop", payload_digest(b"k-drop"), later));
    assert!(matches!(drop_it, Ok(Begin::First)), "k-drop is expired");
}

#[test]
fn torn_ledger_file_fails_reopen_and_leaves_engine_empty() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new());
    engine.create_collection("u", kw_schema()).unwrap();
    index_kw(&engine, "u1", "a@x.com");
    record(&engine, "k-1", b"response k-1", NOW);
    let store = SegmentRdbStore::new(dir.path()).unwrap();
    store.set_ledger_clock(move || NOW).unwrap();
    store.save(&engine, 1).unwrap();

    let ledger_path = generation_dir(dir.path(), &store).join(LEDGER_FILE);
    let mut bytes = std::fs::read(&ledger_path).unwrap();
    bytes[8] ^= 0xFF;
    std::fs::write(&ledger_path, &bytes).unwrap();
    drop(store);

    let restarted = SegmentRdbStore::new(dir.path()).unwrap();
    restarted.set_ledger_clock(move || NOW).unwrap();
    let target = Arc::new(Engine::new());
    let error = restarted
        .reopen_into(&target)
        .expect_err("a torn ledger must fail the reopen");
    assert!(format!("{error:#}").contains("idempotency ledger"));
    assert!(target.stats("u").is_err(), "nothing was installed");
    assert!(target.idempotency_ledger_snapshot().is_none());
    assert!(restarted.load_latest().is_err());
}

#[test]
fn generation_without_ledger_loads_with_no_engine_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new());
    engine.create_collection("u", kw_schema()).unwrap();
    index_kw(&engine, "u1", "a@x.com");
    let store = SegmentRdbStore::new(dir.path()).unwrap();
    store.save(&engine, 7).unwrap();
    assert!(!generation_dir(dir.path(), &store)
        .join(LEDGER_FILE)
        .exists());
    drop(store);

    let restarted = SegmentRdbStore::new(dir.path()).unwrap();
    let (reopened, seq) = restarted.load_latest().unwrap().unwrap();
    assert_eq!(seq, 7);
    assert!(reopened.idempotency_ledger_snapshot().is_none());
}

#[test]
fn reopened_ledger_is_written_by_the_next_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new());
    engine.create_collection("u", kw_schema()).unwrap();
    index_kw(&engine, "u1", "a@x.com");
    record(&engine, "k-1", b"response k-1", NOW);
    let store = SegmentRdbStore::new(dir.path()).unwrap();
    store.set_ledger_clock(move || NOW).unwrap();
    store.save(&engine, 1).unwrap();
    drop(store);

    let restarted = SegmentRdbStore::new(dir.path()).unwrap();
    restarted.set_ledger_clock(move || NOW).unwrap();
    let (reopened, _) = restarted.load_latest().unwrap().unwrap();
    index_kw(&reopened, "u2", "b@x.com");
    let next = SegmentRdbStore::new(dir.path()).unwrap();
    next.set_ledger_clock(move || NOW).unwrap();
    next.save(&reopened, 2).unwrap();

    let mut ledger = read_current_ledger(dir.path(), &next, NOW);
    assert_eq!(ledger.len(), 1);
    assert!(matches!(
        ledger.begin("k-1", payload_digest(b"k-1"), NOW),
        Ok(Begin::Replay(_))
    ));
}

#[test]
fn ledger_debug_output_hides_keys_and_responses() {
    let engine = Engine::new();
    record(&engine, "secret-key", b"secret-response", NOW);
    let text = format!("{:?}", engine.idempotency_ledger_snapshot());
    assert!(!text.contains("secret-key"), "the Debug output shows a key");
    assert!(
        !text.contains("secret-response"),
        "the Debug output shows response bytes"
    );
}
