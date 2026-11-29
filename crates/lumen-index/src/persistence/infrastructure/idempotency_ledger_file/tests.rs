use super::*;
use crate::ingest::domain::idempotency_ledger::{payload_digest, Begin, RETENTION};
use std::time::Duration;

const T0: Duration = Duration::from_secs(1_000);

fn sample(now: Duration) -> IdempotencyLedger {
    let mut ledger = IdempotencyLedger::new();
    assert_eq!(
        ledger.begin("k1", payload_digest(b"a"), now).unwrap(),
        Begin::First
    );
    ledger.complete("k1", b"resp".to_vec(), now).unwrap();
    assert_eq!(
        ledger.begin("k2", payload_digest(b"b"), now).unwrap(),
        Begin::First
    );
    ledger
}

fn file_bytes(dir: &Path) -> Vec<u8> {
    std::fs::read(dir.join(LEDGER_FILE)).expect("the ledger file exists")
}

fn is_torn(result: &Result<Option<IdempotencyLedger>, LedgerFileError>) -> bool {
    matches!(result, Err(LedgerFileError::Torn))
}

#[test]
fn write_then_read_back_keeps_key_digest_and_response() {
    let dir = tempfile::tempdir().unwrap();
    write_ledger_file(dir.path(), &sample(T0)).unwrap();

    let mut ledger = read_ledger_file(dir.path(), T0)
        .unwrap()
        .expect("the file is present");
    assert_eq!(
        ledger.begin("k1", payload_digest(b"a"), T0).unwrap(),
        Begin::Replay(b"resp".to_vec())
    );
    assert_eq!(
        ledger.begin("k1", payload_digest(b"zzz"), T0).unwrap(),
        Begin::Conflict
    );
    assert_eq!(
        ledger.begin("k2", payload_digest(b"b"), T0).unwrap(),
        Begin::InFlight
    );
    assert!(
        !dir.path().join(LEDGER_TEMP_FILE).exists(),
        "a successful write leaves no temp file"
    );
}

#[test]
fn entry_older_than_24_hours_is_dropped_on_load() {
    let dir = tempfile::tempdir().unwrap();
    let mut ledger = IdempotencyLedger::new();
    ledger
        .begin("old", payload_digest(b"a"), Duration::ZERO)
        .unwrap();
    ledger
        .complete("old", b"resp".to_vec(), Duration::ZERO)
        .unwrap();
    write_ledger_file(dir.path(), &ledger).unwrap();

    let expired = read_ledger_file(dir.path(), RETENTION)
        .unwrap()
        .expect("the file is present");
    assert_eq!(expired.len(), 0, "an entry at exactly 24 h is dropped");

    let live = read_ledger_file(dir.path(), RETENTION - Duration::from_nanos(1))
        .unwrap()
        .expect("the file is present");
    assert_eq!(live.len(), 1, "an entry one nanosecond younger is kept");
}

#[test]
fn missing_file_is_none() {
    let dir = tempfile::tempdir().unwrap();
    assert!(matches!(read_ledger_file(dir.path(), T0), Ok(None)));
}

#[test]
fn truncated_file_is_torn() {
    let dir = tempfile::tempdir().unwrap();
    write_ledger_file(dir.path(), &sample(T0)).unwrap();
    let mut bytes = file_bytes(dir.path());
    bytes.pop();
    std::fs::write(dir.path().join(LEDGER_FILE), &bytes).unwrap();

    assert!(is_torn(&read_ledger_file(dir.path(), T0)));
}

#[test]
fn flipped_body_byte_is_torn() {
    // Negative control: a reader without the CRC check would hand this body
    // to decode and must not return Ok(Some(..)) for it.
    let dir = tempfile::tempdir().unwrap();
    write_ledger_file(dir.path(), &sample(T0)).unwrap();
    let mut bytes = file_bytes(dir.path());
    bytes[HEADER_LEN] ^= 0xFF;
    std::fs::write(dir.path().join(LEDGER_FILE), &bytes).unwrap();

    assert!(is_torn(&read_ledger_file(dir.path(), T0)));
}

#[test]
fn wrong_magic_is_torn() {
    let dir = tempfile::tempdir().unwrap();
    write_ledger_file(dir.path(), &sample(T0)).unwrap();
    let mut bytes = file_bytes(dir.path());
    bytes[..4].copy_from_slice(b"XXXX");
    std::fs::write(dir.path().join(LEDGER_FILE), &bytes).unwrap();

    assert!(is_torn(&read_ledger_file(dir.path(), T0)));
}

#[test]
fn length_that_does_not_match_is_torn() {
    let dir = tempfile::tempdir().unwrap();
    write_ledger_file(dir.path(), &sample(T0)).unwrap();
    let mut bytes = file_bytes(dir.path());
    bytes[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
    std::fs::write(dir.path().join(LEDGER_FILE), &bytes).unwrap();

    assert!(is_torn(&read_ledger_file(dir.path(), T0)));
}

#[test]
fn short_file_is_torn() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(LEDGER_FILE), b"LIDL\x01").unwrap();

    assert!(is_torn(&read_ledger_file(dir.path(), T0)));
}

#[test]
fn valid_crc_with_bad_body_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let body = b"abc";
    let mut bytes = Vec::new();
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
    bytes.extend_from_slice(body);
    bytes.extend_from_slice(&crc32fast::hash(body).to_le_bytes());
    std::fs::write(dir.path().join(LEDGER_FILE), &bytes).unwrap();

    assert!(matches!(
        read_ledger_file(dir.path(), T0),
        Err(LedgerFileError::Corrupt(_))
    ));
}

#[test]
fn leftover_temp_file_is_ignored() {
    let dir = tempfile::tempdir().unwrap();
    write_ledger_file(dir.path(), &sample(T0)).unwrap();
    std::fs::write(dir.path().join(LEDGER_TEMP_FILE), b"garbage").unwrap();

    let ledger = read_ledger_file(dir.path(), T0)
        .unwrap()
        .expect("the file is present");
    assert_eq!(ledger.len(), 2);

    // A new write replaces the leftover temp file and succeeds.
    write_ledger_file(dir.path(), &sample(T0)).unwrap();
    assert!(!dir.path().join(LEDGER_TEMP_FILE).exists());
}

#[test]
fn second_write_replaces_the_first() {
    let dir = tempfile::tempdir().unwrap();
    write_ledger_file(dir.path(), &sample(T0)).unwrap();

    let mut other = IdempotencyLedger::new();
    other.begin("only", payload_digest(b"c"), T0).unwrap();
    write_ledger_file(dir.path(), &other).unwrap();

    let mut ledger = read_ledger_file(dir.path(), T0)
        .unwrap()
        .expect("the file is present");
    assert_eq!(ledger.len(), 1);
    assert_eq!(
        ledger.begin("only", payload_digest(b"c"), T0).unwrap(),
        Begin::InFlight
    );
    assert_eq!(
        ledger.begin("k1", payload_digest(b"a"), T0).unwrap(),
        Begin::First
    );
}
