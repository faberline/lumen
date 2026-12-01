use super::*;
use crate::ingest::domain::idempotency_ledger::payload_digest;

const T0: Duration = Duration::from_secs(1_000);

fn begin_bytes() -> Vec<u8> {
    LedgerCommand::Begin {
        key: "k".into(),
        digest: payload_digest(b"a"),
        now: T0,
    }
    .encode()
}

#[test]
fn command_round_trips() {
    let begin = LedgerCommand::Begin {
        key: "k".into(),
        digest: payload_digest(b"a"),
        now: Duration::new(1_000, 7),
    };
    let complete = LedgerCommand::Complete {
        key: "k".into(),
        response: b"resp".to_vec(),
        now: T0,
    };
    let abort = LedgerCommand::Abort { key: "k".into() };
    for command in [begin, complete, abort] {
        let bytes = command.encode();
        assert!(LedgerCommand::is_ledger_command(&bytes));
        assert!(LedgerCommand::decode(&bytes).unwrap() == command);
    }
}

#[test]
fn decode_rejects_bad_input() {
    assert_eq!(
        LedgerCommand::decode(b""),
        Err(LedgerCommandError::Truncated)
    );
    assert_eq!(
        LedgerCommand::decode(b"LIL"),
        Err(LedgerCommandError::Truncated)
    );

    let mut bad_magic = b"XXXX".to_vec();
    bad_magic.extend_from_slice(&[0; 10]);
    assert_eq!(
        LedgerCommand::decode(&bad_magic),
        Err(LedgerCommandError::BadMagic)
    );

    let mut version = begin_bytes();
    version[4] = 9;
    assert_eq!(
        LedgerCommand::decode(&version),
        Err(LedgerCommandError::UnknownVersion(9))
    );

    let mut tag = begin_bytes();
    tag[5] = 7;
    assert_eq!(
        LedgerCommand::decode(&tag),
        Err(LedgerCommandError::UnknownTag(7))
    );

    let mut appended = begin_bytes();
    appended.push(0);
    assert_eq!(
        LedgerCommand::decode(&appended),
        Err(LedgerCommandError::Corrupt)
    );

    let mut cut = begin_bytes();
    cut.pop();
    assert_eq!(
        LedgerCommand::decode(&cut),
        Err(LedgerCommandError::Truncated)
    );

    // Begin: magic(4) version(1) tag(1) key_len(4) key(1) digest(32) secs(8) nanos(4)
    let mut bad_key = begin_bytes();
    bad_key[10] = 0xFF;
    assert_eq!(
        LedgerCommand::decode(&bad_key),
        Err(LedgerCommandError::Corrupt)
    );

    let mut bad_nanos = begin_bytes();
    let nanos_at = bad_nanos.len() - 4;
    bad_nanos[nanos_at..].copy_from_slice(&1_000_000_000u32.to_le_bytes());
    assert_eq!(
        LedgerCommand::decode(&bad_nanos),
        Err(LedgerCommandError::Corrupt)
    );

    // Complete with a response length of u32::MAX and no bytes behind it.
    let mut huge = vec![];
    huge.extend_from_slice(MAGIC);
    huge.push(VERSION);
    huge.push(1);
    huge.extend_from_slice(&1u32.to_le_bytes());
    huge.push(b'k');
    huge.extend_from_slice(&u32::MAX.to_le_bytes());
    assert_eq!(
        LedgerCommand::decode(&huge),
        Err(LedgerCommandError::Truncated)
    );
}

#[test]
fn debug_hides_key_and_response() {
    let text = format!(
        "{:?}",
        LedgerCommand::Complete {
            key: "secret-key".into(),
            response: b"secret-body".to_vec(),
            now: T0,
        }
    );
    assert!(!text.contains("secret-key"));
    assert!(!text.contains("secret-body"));
}
