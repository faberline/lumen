//! Ledger commands (`LILC`) replicated through the Raft log: every replica
//! that applies the same committed entries answers the same way.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use raft_runtime::{Index, RaftStateMachine};

use crate::index::application::engine::{raft_dispatch::ApplyOutcome, Engine};
use crate::ingest::application::engine_sm::EngineSm;
use crate::ingest::domain::idempotency_ledger::{payload_digest, Begin, RETENTION};
use crate::ingest::domain::ledger_command::LedgerCommand;
use crate::ingest::domain::wal_record::WalRecord;
use crate::shared_kernel::log_entry::RaftLogEntry;
use crate::shared_kernel::types::{
    document::{FieldValue, IndexItem, IndexRequest},
    schema::{CreateCollectionRequest, FieldSpec, FieldType},
};

const T0: Duration = Duration::from_secs(1_000);

fn begin(key: &str, text: &str, now: Duration) -> LedgerCommand {
    LedgerCommand::Begin {
        key: key.into(),
        digest: payload_digest(text.as_bytes()),
        now,
    }
}

fn complete(key: &str, response: &[u8], now: Duration) -> LedgerCommand {
    LedgerCommand::Complete {
        key: key.into(),
        response: response.to_vec(),
        now,
    }
}

/// Applies one ledger command at log index `n` and returns its outcome.
fn apply_cmd(sm: &EngineSm, n: u64, cmd: LedgerCommand) -> anyhow::Result<ApplyOutcome> {
    sm.apply(Index::new(n), &cmd.encode()).unwrap();
    sm.take_outcome(n)
}

fn fresh() -> Arc<EngineSm> {
    EngineSm::new(Arc::new(Engine::new()), 0)
}

fn is_first(outcome: &anyhow::Result<ApplyOutcome>) -> bool {
    matches!(outcome, Ok(ApplyOutcome::LedgerBegin(Begin::First)))
}

fn is_in_flight(outcome: &anyhow::Result<ApplyOutcome>) -> bool {
    matches!(outcome, Ok(ApplyOutcome::LedgerBegin(Begin::InFlight)))
}

fn is_conflict(outcome: &anyhow::Result<ApplyOutcome>) -> bool {
    matches!(outcome, Ok(ApplyOutcome::LedgerBegin(Begin::Conflict)))
}

fn is_replay(outcome: &anyhow::Result<ApplyOutcome>, bytes: &[u8]) -> bool {
    matches!(outcome, Ok(ApplyOutcome::LedgerBegin(Begin::Replay(r))) if r == bytes)
}

#[test]
fn follower_answers_like_the_leader() {
    let leader = fresh();
    let follower = fresh();
    let log = [
        begin("k", "a", T0),
        begin("k", "a", T0),
        complete("k", b"resp", T0),
        begin("k", "a", T0),
        begin("k", "b", T0),
    ];
    for (i, cmd) in log.into_iter().enumerate() {
        let n = (i + 1) as u64;
        let l = apply_cmd(&leader, n, cmd.clone());
        let f = apply_cmd(&follower, n, cmd);
        assert_eq!(format!("{l:?}"), format!("{f:?}"), "index {n}");
        match n {
            1 => assert!(is_first(&l)),
            2 => assert!(is_in_flight(&l)),
            3 => assert!(matches!(l, Ok(ApplyOutcome::LedgerCompleted))),
            4 => assert!(is_replay(&l, b"resp")),
            5 => assert!(is_conflict(&l)),
            _ => unreachable!(),
        }
    }
}

#[test]
fn new_leader_answers_for_every_key_accepted_before_the_change() {
    let old = fresh();
    let new = fresh();
    let before = [
        begin("k1", "d1", T0),
        complete("k1", b"r1", T0),
        begin("k2", "d2", T0),
    ];
    for (i, cmd) in before.into_iter().enumerate() {
        let n = (i + 1) as u64;
        assert!(apply_cmd(&old, n, cmd.clone()).is_ok());
        assert!(apply_cmd(&new, n, cmd).is_ok());
    }
    // After the change, the new leader proposes through its own log.
    let after = [
        begin("k1", "d1", T0),
        begin("k2", "d2", T0),
        begin("k1", "d2", T0),
    ];
    for (i, cmd) in after.into_iter().enumerate() {
        let n = (i + 4) as u64;
        let outcome = apply_cmd(&new, n, cmd.clone());
        let on_old = apply_cmd(&old, n, cmd);
        assert_eq!(format!("{outcome:?}"), format!("{on_old:?}"), "index {n}");
        match n {
            4 => assert!(is_replay(&outcome, b"r1")),
            5 => assert!(is_in_flight(&outcome)),
            6 => assert!(is_conflict(&outcome)),
            _ => unreachable!(),
        }
    }
}

#[test]
fn two_replicas_first_use_yields_one_first() {
    // Same bytes, two proposals; the Raft log order is the only order.
    let a = fresh();
    let b = fresh();
    for sm in [&a, &b] {
        let first = apply_cmd(sm, 1, begin("k", "d", T0));
        let second = apply_cmd(sm, 2, begin("k", "d", T0));
        assert!(is_first(&first));
        assert!(is_in_flight(&second));
    }
}

#[test]
fn expired_entry_is_first_again() {
    let leader = fresh();
    let follower = fresh();
    let log = [
        begin("k", "d", T0),
        complete("k", b"r", T0),
        begin("k", "d", T0 + RETENTION + Duration::from_secs(1)),
    ];
    for (i, cmd) in log.into_iter().enumerate() {
        let n = (i + 1) as u64;
        let l = apply_cmd(&leader, n, cmd.clone());
        let f = apply_cmd(&follower, n, cmd);
        if n == 3 {
            assert!(is_first(&l));
            assert!(is_first(&f));
        }
    }
}

#[test]
fn ledger_error_is_an_outcome_and_applied_advances() {
    let sm = fresh();
    // Complete for a key that was never reserved.
    let outcome = apply_cmd(&sm, 1, complete("k", b"r", T0));
    assert!(outcome.is_err());
    assert_eq!(sm.applied_index(), Index::new(1));
    // The state machine is not failed: the next command applies.
    assert!(is_first(&apply_cmd(&sm, 2, begin("k", "d", T0))));
    assert_eq!(sm.applied_index(), Index::new(2));
}

#[test]
fn engine_without_a_ledger_creates_one_on_first_command() {
    let engine = Arc::new(Engine::new());
    let sm = EngineSm::new(engine.clone(), 0);
    assert!(engine.idempotency_ledger_snapshot().is_none());
    assert!(is_first(&apply_cmd(&sm, 1, begin("k", "d", T0))));
    let ledger = engine.idempotency_ledger_snapshot().expect("ledger");
    assert_eq!(ledger.len(), 1);
}

#[test]
fn follower_that_ignores_the_ledger_entry_fails_the_replay_test() {
    // `full` applies the whole reservation and completion, then probes.
    let full = fresh();
    assert!(is_first(&apply_cmd(&full, 1, begin("k", "d", T0))));
    assert!(apply_cmd(&full, 2, complete("k", b"resp", T0)).is_ok());
    let probe_full = apply_cmd(&full, 3, begin("k", "d", T0));
    assert!(is_replay(&probe_full, b"resp"));

    // `lazy` skips the entries for `k` and applies only an unrelated key.
    let lazy = fresh();
    assert!(is_first(&apply_cmd(&lazy, 1, begin("other", "x", T0))));
    let probe_lazy = apply_cmd(&lazy, 2, begin("k", "d", T0));
    assert!(is_first(&probe_lazy));
    assert!(!is_replay(&probe_lazy, b"resp"));
}

#[test]
fn ledger_command_does_not_disturb_data_records() {
    let engine = Arc::new(Engine::new());
    let sm = EngineSm::new(engine.clone(), 0);
    let mut fields = BTreeMap::new();
    fields.insert(
        "n".to_string(),
        FieldSpec {
            field_type: FieldType::Number,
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
    let create = WalRecord::new(RaftLogEntry::CreateCollection {
        collection_id: "docs".into(),
        req: CreateCollectionRequest { fields },
    })
    .encode()
    .unwrap();
    sm.apply(Index::new(1), &create).unwrap();

    assert!(is_first(&apply_cmd(&sm, 2, begin("k", "d", T0))));

    let index = WalRecord::new(RaftLogEntry::Index {
        collection_id: "docs".into(),
        req: IndexRequest {
            items: vec![IndexItem {
                external_id: "d1".into(),
                field: "n".into(),
                value: FieldValue::Number(42.0),
                version: None,
            }],
            request_id: None,
        },
    })
    .encode()
    .unwrap();
    sm.apply(Index::new(3), &index).unwrap();
    match sm.take_outcome(3) {
        Ok(ApplyOutcome::Indexed(r)) => assert_eq!(r.indexed, 1),
        other => panic!("expected Indexed, got {other:?}"),
    }
    assert_eq!(engine.stats("docs").unwrap().documents_indexed, 1);
}
