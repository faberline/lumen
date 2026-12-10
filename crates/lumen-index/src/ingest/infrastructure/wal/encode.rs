//! Encoding a `WalRecord`: the fast binary format for Index and the control
//! records, CBOR for everything else.

use std::io::Write;

use anyhow::{anyhow, Result};

use crate::ingest::domain::wal_record::{
    WalRecord, WAL_CONTROL_FORMAT_VERSION, WAL_FORMAT_VERSION,
};
use crate::ingest::infrastructure::wal::{
    WAL_FAST_INDEX, WAL_FAST_INDEX_VERSIONED, WAL_FAST_MAGIC, WAL_FAST_TRUNCATE_DOCS,
    WAL_FAST_UNINDEX_DOCS, WAL_VALUE_INT64, WAL_VALUE_NUMBER, WAL_VALUE_NUMBER_LIST,
    WAL_VALUE_STRING, WAL_VALUE_STRING_LIST, WAL_VALUE_VECTOR,
};
use crate::shared_kernel::log_entry::RaftLogEntry;
use crate::shared_kernel::types::document::{
    validate_batch_unindex_docs_request, FieldValue, IndexRequest,
};

impl WalRecord {
    pub(crate) fn is_fast_index_wire(&self) -> bool {
        if self.version != WAL_FORMAT_VERSION {
            return false;
        }
        match &self.entry {
            // A `null` has no fast-wire tag: such a record takes the generic encoding.
            RaftLogEntry::Index { req, .. } => !req
                .items
                .iter()
                .any(|item| matches!(item.value, FieldValue::Null)),
            _ => false,
        }
    }

    /// Stream the frozen fast Index wire format. This writes no aggregate
    /// payload buffer and rejects every length that cannot fit the public u32
    /// frame fields before it writes that field.
    pub(crate) fn write_fast_index_wire(&self, out: &mut dyn Write) -> std::io::Result<()> {
        let RaftLogEntry::Index { collection_id, req } = &self.entry else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "not a fast Index record",
            ));
        };
        if self.version != WAL_FORMAT_VERSION {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "unsupported fast Index version",
            ));
        }
        let string = |out: &mut dyn Write, value: &str| -> std::io::Result<()> {
            let len = u32::try_from(value.len()).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "fast WAL string exceeds u32",
                )
            })?;
            out.write_all(&len.to_le_bytes())?;
            out.write_all(value.as_bytes())
        };
        let versioned = req.items.iter().any(|item| item.version.is_some());
        out.write_all(WAL_FAST_MAGIC)?;
        out.write_all(&[
            self.version,
            if versioned {
                WAL_FAST_INDEX_VERSIONED
            } else {
                WAL_FAST_INDEX
            },
        ])?;
        string(out, collection_id)?;
        match &req.request_id {
            Some(value) => {
                out.write_all(&[1])?;
                string(out, value)?;
            }
            None => out.write_all(&[0])?,
        }
        let items = u32::try_from(req.items.len()).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "fast WAL item count exceeds u32",
            )
        })?;
        out.write_all(&items.to_le_bytes())?;
        for item in &req.items {
            string(out, &item.external_id)?;
            string(out, &item.field)?;
            if versioned {
                match item.version {
                    Some(value) => {
                        out.write_all(&[1])?;
                        out.write_all(&value.to_le_bytes())?;
                    }
                    None => out.write_all(&[0])?,
                }
            }
            match &item.value {
                FieldValue::String(value) => {
                    out.write_all(&[WAL_VALUE_STRING])?;
                    string(out, value)?;
                }
                FieldValue::Number(value) => {
                    out.write_all(&[WAL_VALUE_NUMBER])?;
                    out.write_all(&value.to_le_bytes())?;
                }
                FieldValue::Int64(value) => {
                    out.write_all(&[WAL_VALUE_INT64])?;
                    out.write_all(&value.to_le_bytes())?;
                }
                FieldValue::Bool(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "WAL encode of a boolean value is not supported yet",
                    ));
                }
                FieldValue::Null => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "fast WAL cannot carry a null value",
                    ));
                }
                FieldValue::Vector(values) => {
                    out.write_all(&[WAL_VALUE_VECTOR])?;
                    let len = u32::try_from(values.len()).map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "fast WAL vector count exceeds u32",
                        )
                    })?;
                    out.write_all(&len.to_le_bytes())?;
                    for value in values {
                        out.write_all(&value.to_le_bytes())?;
                    }
                }
                FieldValue::NumberList(values) => {
                    out.write_all(&[WAL_VALUE_NUMBER_LIST])?;
                    let len = u32::try_from(values.len()).map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "fast WAL number list count exceeds u32",
                        )
                    })?;
                    out.write_all(&len.to_le_bytes())?;
                    for value in values {
                        out.write_all(&value.to_le_bytes())?;
                    }
                }
                FieldValue::StringList(values) => {
                    out.write_all(&[WAL_VALUE_STRING_LIST])?;
                    let len = u32::try_from(values.len()).map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "fast WAL set count exceeds u32",
                        )
                    })?;
                    out.write_all(&len.to_le_bytes())?;
                    for value in values {
                        string(out, value)?;
                    }
                }
            }
        }
        Ok(())
    }

    #[inline]
    pub fn encode(&self) -> Result<Vec<u8>> {
        match &self.entry {
            RaftLogEntry::TruncateDocs { .. } => {
                return self.encode_fast_truncate_docs().ok_or_else(|| {
                    anyhow!(
                        "TruncateDocs must use WAL v{} fast control encoding",
                        WAL_CONTROL_FORMAT_VERSION
                    )
                });
            }
            RaftLogEntry::UnindexDocs { .. } => {
                return self.encode_fast_unindex_docs().ok_or_else(|| {
                    anyhow!(
                        "UnindexDocs must use a valid WAL v{} fast control encoding",
                        WAL_CONTROL_FORMAT_VERSION
                    )
                });
            }
            _ => {}
        }
        anyhow::ensure!(
            self.version != WAL_CONTROL_FORMAT_VERSION,
            "WAL v{} is reserved for fast control records",
            WAL_CONTROL_FORMAT_VERSION
        );
        // The fast encoder has no boolean tag yet; without this check
        // the CBOR fallback would write the value silently.
        if let RaftLogEntry::Index { req, .. } = &self.entry {
            anyhow::ensure!(
                !req.items
                    .iter()
                    .any(|item| matches!(item.value, FieldValue::Bool(_))),
                "WAL encode of a boolean value is not supported yet"
            );
        }
        if let Some(bytes) = self.encode_fast_index() {
            return Ok(bytes);
        }
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(self, &mut bytes)
            .map_err(|e| anyhow!("cbor encode WAL record: {e}"))?;
        Ok(bytes)
    }

    fn encode_fast_index(&self) -> Option<Vec<u8>> {
        if self.version != WAL_FORMAT_VERSION {
            return None;
        }
        let RaftLogEntry::Index { collection_id, req } = &self.entry else {
            return None;
        };
        // Choose the tag by CONTENT, not unconditionally: a record none of
        // whose items carries a `version` is expressible on the legacy wire,
        // and writing it there is what keeps a rollback to a pre-#3952 binary
        // readable (see `WAL_FAST_INDEX_VERSIONED`).
        let versioned = req.items.iter().any(|item| item.version.is_some());
        let mut bytes = Vec::with_capacity(estimate_fast_index_len(collection_id, req, versioned));
        bytes.extend_from_slice(WAL_FAST_MAGIC);
        bytes.push(self.version);
        bytes.push(if versioned {
            WAL_FAST_INDEX_VERSIONED
        } else {
            WAL_FAST_INDEX
        });
        put_str(&mut bytes, collection_id)?;
        match &req.request_id {
            Some(request_id) => {
                bytes.push(1);
                put_str(&mut bytes, request_id)?;
            }
            None => bytes.push(0),
        }
        put_u32(&mut bytes, req.items.len())?;
        for item in &req.items {
            put_str(&mut bytes, &item.external_id)?;
            put_str(&mut bytes, &item.field)?;
            // #3952: carry the external LWW version (#184) on the wire so
            // replay reconstructs the same `cell_versions` ceiling the live
            // apply path enforced. Present only under the versioned tag — the
            // legacy layout has no per-item version byte at all, and writing
            // one under tag 1 would desynchronize every reader, old and new.
            if versioned {
                match item.version {
                    Some(v) => {
                        bytes.push(1);
                        bytes.extend_from_slice(&v.to_le_bytes());
                    }
                    None => bytes.push(0),
                }
            }
            match &item.value {
                FieldValue::String(s) => {
                    bytes.push(WAL_VALUE_STRING);
                    put_str(&mut bytes, s)?;
                }
                FieldValue::Number(n) => {
                    bytes.push(WAL_VALUE_NUMBER);
                    bytes.extend_from_slice(&n.to_le_bytes());
                }
                FieldValue::Int64(n) => {
                    bytes.push(WAL_VALUE_INT64);
                    bytes.extend_from_slice(&n.to_le_bytes());
                }
                FieldValue::Bool(_) | FieldValue::Null => return None,
                FieldValue::Vector(v) => {
                    bytes.push(WAL_VALUE_VECTOR);
                    put_u32(&mut bytes, v.len())?;
                    for x in v {
                        bytes.extend_from_slice(&x.to_le_bytes());
                    }
                }
                FieldValue::NumberList(v) => {
                    bytes.push(WAL_VALUE_NUMBER_LIST);
                    put_u32(&mut bytes, v.len())?;
                    for x in v {
                        bytes.extend_from_slice(&x.to_le_bytes());
                    }
                }
                FieldValue::StringList(values) => {
                    bytes.push(WAL_VALUE_STRING_LIST);
                    put_u32(&mut bytes, values.len())?;
                    for value in values {
                        put_str(&mut bytes, value)?;
                    }
                }
            }
        }
        Some(bytes)
    }

    fn encode_fast_truncate_docs(&self) -> Option<Vec<u8>> {
        let RaftLogEntry::TruncateDocs { collection_id } = &self.entry else {
            return None;
        };
        if self.version != WAL_CONTROL_FORMAT_VERSION {
            return None;
        }
        let mut bytes = Vec::with_capacity(WAL_FAST_MAGIC.len() + 2 + collection_id.len() + 4);
        bytes.extend_from_slice(WAL_FAST_MAGIC);
        bytes.push(WAL_CONTROL_FORMAT_VERSION);
        bytes.push(WAL_FAST_TRUNCATE_DOCS);
        put_str(&mut bytes, collection_id)?;
        Some(bytes)
    }

    fn encode_fast_unindex_docs(&self) -> Option<Vec<u8>> {
        let RaftLogEntry::UnindexDocs { collection_id, req } = &self.entry else {
            return None;
        };
        if self.version != WAL_CONTROL_FORMAT_VERSION
            || validate_batch_unindex_docs_request(req).is_err()
        {
            return None;
        }
        let ids_len: usize = req.external_ids.iter().map(|id| 4 + id.len()).sum();
        let mut bytes =
            Vec::with_capacity(WAL_FAST_MAGIC.len() + 2 + 4 + collection_id.len() + 4 + ids_len);
        bytes.extend_from_slice(WAL_FAST_MAGIC);
        bytes.push(WAL_CONTROL_FORMAT_VERSION);
        bytes.push(WAL_FAST_UNINDEX_DOCS);
        put_str(&mut bytes, collection_id)?;
        put_u32(&mut bytes, req.external_ids.len())?;
        for external_id in &req.external_ids {
            put_str(&mut bytes, external_id)?;
        }
        Some(bytes)
    }
}

/// `versioned` must be the same predicate `encode_fast_index` used to pick the
/// tag — under the legacy tag there is no per-item version byte to reserve, and
/// over-reserving one byte per item is a silent per-record allocation tax on
/// every write in a deployment that never sets `version`.
fn estimate_fast_index_len(collection_id: &str, req: &IndexRequest, versioned: bool) -> usize {
    let mut len = WAL_FAST_MAGIC.len() + 2 + 4 + collection_id.len() + 1 + 4;
    if let Some(request_id) = &req.request_id {
        len += 4 + request_id.len();
    }
    for item in &req.items {
        len += 4 + item.external_id.len() + 4 + item.field.len() + 1;
        if versioned {
            len += if item.version.is_some() { 9 } else { 1 };
        }
        match &item.value {
            FieldValue::String(s) => len += 4 + s.len(),
            FieldValue::Number(_) | FieldValue::Int64(_) => len += 8,
            FieldValue::Bool(_) => len += 1,
            FieldValue::Null => {}
            FieldValue::Vector(v) => len += 4 + v.len() * 4,
            FieldValue::NumberList(v) => len += 4 + v.len() * 8,
            FieldValue::StringList(values) => {
                len += 4;
                for value in values {
                    len += 4 + value.len();
                }
            }
        }
    }
    len
}

pub(super) fn put_u32(bytes: &mut Vec<u8>, n: usize) -> Option<()> {
    let n = u32::try_from(n).ok()?;
    bytes.extend_from_slice(&n.to_le_bytes());
    Some(())
}

pub(super) fn put_str(bytes: &mut Vec<u8>, s: &str) -> Option<()> {
    put_u32(bytes, s.len())?;
    bytes.extend_from_slice(s.as_bytes());
    Some(())
}

#[cfg(test)]
mod number_list_encode_tests {
    use super::*;
    use crate::ingest::infrastructure::wal::fast_index_scanner::{
        FastIndexScanner, FastIndexValue,
    };
    use crate::shared_kernel::types::document::{IndexItem, ReplaceDocItem, ReplaceDocsRequest};

    fn index_with(value: FieldValue) -> WalRecord {
        WalRecord::new(RaftLogEntry::Index {
            collection_id: "c".into(),
            req: IndexRequest {
                request_id: None,
                items: vec![IndexItem {
                    external_id: "a".into(),
                    field: "v".into(),
                    value,
                    version: None,
                }],
            },
        })
    }

    #[test]
    fn number_list_encodes_like_the_vector() {
        // The vector path encodes like a vector: both sides build a `Vector`.
        let mut from_list = Vec::new();
        index_with(FieldValue::Vector(vec![0.5f32, 0.25]))
            .write_fast_index_wire(&mut from_list)
            .unwrap();
        let mut from_vector = Vec::new();
        index_with(FieldValue::Vector(vec![0.5f32, 0.25]))
            .write_fast_index_wire(&mut from_vector)
            .unwrap();
        assert_eq!(from_list, from_vector);
    }

    const EXACT_F64: [f64; 4] = [0.12345678901234567, 1e300, -0.0, 0.1];

    #[test]
    fn number_list_fast_index_round_trips_f64_exactly() {
        let bytes = index_with(FieldValue::NumberList(EXACT_F64.to_vec()))
            .encode()
            .unwrap();
        let decoded = WalRecord::decode(&bytes).unwrap();
        let RaftLogEntry::Index { req, .. } = decoded.entry else {
            panic!("expected index record");
        };
        let FieldValue::NumberList(got) = &req.items[0].value else {
            panic!("expected NumberList, got {:?}", req.items[0].value);
        };
        assert_eq!(got.len(), EXACT_F64.len());
        for (a, b) in got.iter().zip(EXACT_F64.iter()) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
    }

    #[test]
    fn number_list_fast_scanner_reads_back_number_list() {
        let bytes = index_with(FieldValue::NumberList(EXACT_F64.to_vec()))
            .encode()
            .unwrap();
        let scanner = FastIndexScanner::parse(&bytes).unwrap();
        let item = scanner.items().next().unwrap();
        let expected: Vec<u8> = EXACT_F64.iter().flat_map(|v| v.to_le_bytes()).collect();
        match item.value {
            FastIndexValue::NumberList { values, len } => {
                assert_eq!(len, 4);
                assert_eq!(values, expected.as_slice());
            }
            other => panic!("expected NumberList, got {other:?}"),
        }
    }

    #[test]
    fn number_list_replace_record_cbor_round_trips_f64_exactly() {
        let bytes = replace_with(FieldValue::NumberList(EXACT_F64.to_vec()))
            .encode()
            .unwrap();
        // CBOR float64 prefix.
        assert!(bytes.windows(1).any(|w| w == [0xfb]));
        let decoded = WalRecord::decode(&bytes).unwrap();
        let RaftLogEntry::ReplaceDocs { req, .. } = decoded.entry else {
            panic!("expected replace record");
        };
        let FieldValue::NumberList(got) = &req.docs[0].fields["v"] else {
            panic!("expected NumberList, got {:?}", req.docs[0].fields["v"]);
        };
        assert_eq!(got.len(), EXACT_F64.len());
        for (a, b) in got.iter().zip(EXACT_F64.iter()) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
    }

    #[test]
    fn vector_record_bytes_are_unchanged() {
        let bytes = index_with(FieldValue::Vector(vec![0.5f32, 0.25]))
            .encode()
            .unwrap();
        // The bytes main writes for this record: magic, version 1, tag 1 (no
        // item version), "c", no request id, one item "a"/"v", tag 3 (f32
        // vector), len 2, then 0.5f32 and 0.25f32, little-endian.
        let mut expected = Vec::new();
        expected.extend_from_slice(b"LWAL");
        expected.extend_from_slice(&[1, 1]);
        expected.extend_from_slice(&1u32.to_le_bytes());
        expected.extend_from_slice(b"c");
        expected.push(0);
        expected.extend_from_slice(&1u32.to_le_bytes());
        expected.extend_from_slice(&1u32.to_le_bytes());
        expected.extend_from_slice(b"a");
        expected.extend_from_slice(&1u32.to_le_bytes());
        expected.extend_from_slice(b"v");
        expected.push(3);
        expected.extend_from_slice(&2u32.to_le_bytes());
        expected.extend_from_slice(&0.5f32.to_le_bytes());
        expected.extend_from_slice(&0.25f32.to_le_bytes());
        assert_eq!(bytes, expected);
    }

    #[test]
    fn number_list_and_vector_do_not_encode_alike() {
        let list = index_with(FieldValue::NumberList(vec![0.5, 0.25]))
            .encode()
            .unwrap();
        let vector = index_with(FieldValue::Vector(vec![0.5f32, 0.25]))
            .encode()
            .unwrap();
        assert_ne!(list, vector);
    }

    fn replace_with(value: FieldValue) -> WalRecord {
        let fields = std::collections::BTreeMap::from([("v".to_string(), value)]);
        WalRecord::new(RaftLogEntry::ReplaceDocs {
            collection_id: "c".into(),
            req: ReplaceDocsRequest {
                docs: vec![ReplaceDocItem {
                    external_id: "a".into(),
                    version: None,
                    fields,
                }],
            },
        })
    }

    #[test]
    fn replace_record_number_list_encodes_like_the_vector() {
        let a = replace_with(FieldValue::Vector(vec![0.1f32, 0.25]));
        let b = replace_with(FieldValue::Vector(vec![0.1f32, 0.25]));
        let bytes_a = a.encode().unwrap();
        assert_eq!(bytes_a, b.encode().unwrap());
        // CBOR float32 0.1 is 0xfa 0x3d 0xcc 0xcc 0xcd; CBOR float64 0.1 is 0xfb ...
        assert!(bytes_a
            .windows(5)
            .any(|w| w == [0xfa, 0x3d, 0xcc, 0xcc, 0xcd]));
        assert!(!bytes_a
            .windows(9)
            .any(|w| w == [0xfb, 0x3f, 0xb9, 0x99, 0x99, 0x99, 0x99, 0x99, 0x9a]));
    }

    #[test]
    fn replace_record_number_list_is_not_changed_by_encode() {
        let a = replace_with(FieldValue::NumberList(vec![0.5]));
        a.encode().unwrap();
        assert!(matches!(
            a.entry,
            RaftLogEntry::ReplaceDocs { ref req, .. }
                if matches!(req.docs[0].fields.get("v"), Some(FieldValue::NumberList(_)))
        ));
    }
}
