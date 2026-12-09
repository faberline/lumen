//! Search requests and responses: one search, a paged scan of a collection, a
//! batch of searches, and duplicate detection.

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::types::query::{QueryNode, SortSpec};

// ---------------------------------------------------------------------------
// Search
// ---------------------------------------------------------------------------

/// Largest `limit` a `/search` request may ask for. A larger value is rejected
/// with HTTP 400 `invalid_pagination`.
pub const MAX_SEARCH_LIMIT: u32 = 1_000;

/// Largest `offset` a `/search` request may ask for. A larger value is rejected
/// with HTTP 400 `invalid_pagination`.
pub const MAX_SEARCH_OFFSET: u64 = 10_000;

/// A `SearchRequest` has no `query`. Display: `query is required`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchRequestError;

impl std::fmt::Display for SearchRequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("query is required")
    }
}

impl std::error::Error for SearchRequestError {}

impl SearchRequest {
    /// The query of this request, or [`SearchRequestError`] when it has none.
    pub fn legacy_query(&self) -> Result<&QueryNode, SearchRequestError> {
        self.query.as_ref().ok_or(SearchRequestError)
    }
}

/// `POST /collections/{id}/search` body.
///
/// A request with `query`, `scoring` and `filter` all absent means match-all: every document of the collection in external-ID order, each hit with a null score.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SearchRequest {
    /// Absent together with absent `scoring` and `filter` means match-all:
    /// every document in external-ID order, each with a null score.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub query: Option<QueryNode>,
    /// At most 1000; a larger value is rejected with 400 `invalid_pagination`.
    #[serde(default = "default_limit")]
    pub limit: u32,
    /// Zero-based deep-page jump applied after filtering and global
    /// score/field ordering. Defaults to zero. At most 10000; a larger value is
    /// rejected with 400 `invalid_pagination`. `offset` and `cursor` are
    /// mutually exclusive; use an offset for a direct jump, then issue another
    /// offset request or restart cursor pagination from the first page.
    #[serde(default)]
    #[schema(default = 0)]
    pub offset: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Optional caller-owned routing key. Reserved: it does not narrow shard
    /// fan-out while writes cannot carry it, because writes place every
    /// document by `external_id`; a search with `routing_key` returns the same
    /// hits and `total` as the same search without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_key: Option<String>,
    /// Sort results by one or more fields instead of by relevance score.
    /// When absent, results are ranked by score (BM25 / constant) then
    /// external_id. Number and keyword fields are sortable (up to 4 keys);
    /// single number-field sorts use the keyset planner, keyword and composite
    /// sorts use the materialized fallback. Rows missing a sort-key value
    /// follow the per-key `missing` mode: `exclude` (the default) drops them
    /// from the page and from `total`; `first`/`last` keep them — placed
    /// before/after all present values and counted in `total`, like SQL
    /// `NULLS FIRST`/`NULLS LAST`. A query containing `has_child` can be
    /// sorted by parent fields; it routes through the materialized sort path
    /// with exact `total`. `sort` remains incompatible with `knn`, `rrf`, and
    /// `hamming`. Legacy offset cursors remain incompatible with the normal
    /// keyset sort path; the native `offset` field deliberately selects the
    /// exact materialized deep-page path instead. Page sequentially with the
    /// keyset cursor returned by a first-page request, or jump directly with
    /// `offset`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<Vec<SortSpec>>,
    /// How `total` is counted. Defaults to `up_to` with `limit` 10000. `exact`
    /// counts every match; `none` and `up_to` may stop early, so `total` is a
    /// lower bound (at least the returned page size). The legacy JSON bools
    /// `true` and `false` mean `exact` and `none`.
    #[serde(default = "default_track_total")]
    pub track_total: TrackTotal,
    /// Collapse (field-collapse / group-by) on a keyword field: return ONE hit
    /// per distinct value of this field, scored by the MAX member score, ranked
    /// over groups. `hit.external_id` becomes the collapse value, `total` the
    /// distinct-group count. Used for nested `group` search: filter the child
    /// collection, collapse by `parent_row_id` → distinct matching parents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collapse: Option<String>,
    /// Scoring: refused with 400 until #313 lands.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scoring: Option<QueryNode>,
    /// Filter: alone (no `query`, no `scoring`) it is the whole query and every
    /// hit has a null score. Together with `query` or `scoring` it is refused
    /// with 400 until #313 lands.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<QueryNode>,
}

fn default_limit() -> u32 {
    20
}

fn default_track_total() -> TrackTotal {
    TrackTotal::default()
}

/// How a search counts `total`. Wire forms: `{"mode":"none"}`,
/// `{"mode":"up_to","limit":50}`, `{"mode":"exact"}`. The legacy JSON bools
/// are still accepted: `true` is `exact`, `false` is `none`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum TrackTotal {
    /// Do not count past the page. `total` is a lower bound.
    None,
    /// Count up to `limit` matches. `total` is a lower bound above `limit`.
    UpTo {
        /// Largest count the engine must reach before it may stop early.
        limit: u64,
    },
    /// Count every match. `total` is exact.
    Exact,
}

impl Default for TrackTotal {
    fn default() -> Self {
        TrackTotal::UpTo { limit: 10_000 }
    }
}

impl TrackTotal {
    /// True only for [`TrackTotal::Exact`]: the engine takes the exact path.
    pub fn is_exact(&self) -> bool {
        matches!(self, TrackTotal::Exact)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TrackTotalWire {
    Bool(bool),
    Tagged(TrackTotalTagged),
}

#[derive(Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
enum TrackTotalTagged {
    None,
    UpTo { limit: u64 },
    Exact,
}

impl<'de> Deserialize<'de> for TrackTotal {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(match TrackTotalWire::deserialize(deserializer)? {
            TrackTotalWire::Bool(true) => TrackTotal::Exact,
            TrackTotalWire::Bool(false) => TrackTotal::None,
            TrackTotalWire::Tagged(TrackTotalTagged::None) => TrackTotal::None,
            TrackTotalWire::Tagged(TrackTotalTagged::UpTo { limit }) => TrackTotal::UpTo { limit },
            TrackTotalWire::Tagged(TrackTotalTagged::Exact) => TrackTotal::Exact,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SearchHit {
    pub external_id: String,
    #[serde(default)]
    pub score: Option<f32>,
}

/// Whether [`TotalHits::value`] is the exact count or a lower bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum TotalRelation {
    /// `value` is the exact number of matches.
    Eq,
    /// `value` is a lower bound: there are at least this many matches.
    Gte,
}

/// The match count of a search as a value and a relation. `value` is the
/// decimal string of a `u64`, so a count above 2^53 keeps every digit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TotalHits {
    pub value: String,
    pub relation: TotalRelation,
}

impl TotalHits {
    /// The `total_hits` of a search. `complete` is true when the engine knows
    /// that `total` counted every match. `None` for [`TrackTotal::None`].
    pub fn from_count(total: u64, track: TrackTotal, complete: bool) -> Option<TotalHits> {
        match track {
            TrackTotal::None => None,
            TrackTotal::Exact => Some(TotalHits {
                value: total.to_string(),
                relation: TotalRelation::Eq,
            }),
            TrackTotal::UpTo { limit } => {
                if total > limit {
                    Some(TotalHits {
                        value: limit.to_string(),
                        relation: TotalRelation::Gte,
                    })
                } else {
                    Some(TotalHits {
                        value: total.to_string(),
                        relation: if complete {
                            TotalRelation::Eq
                        } else {
                            TotalRelation::Gte
                        },
                    })
                }
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SearchResponse {
    pub hits: Vec<SearchHit>,
    pub total: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    pub took_ms: u64,
    /// Server-side engine time in microseconds — the same measurement as
    /// `took_ms` at sub-millisecond resolution, so callers can see how fast the
    /// engine answered when `took_ms` rounds to 0.
    #[serde(default)]
    pub took_us: u64,
    /// The match count with its relation. `null` when `track_total` is `none`.
    #[serde(default)]
    pub total_hits: Option<TotalHits>,
}

/// `POST /collections/{id}/search:all` body. This is an explicitly expensive
/// full-materialization operation for export/maintenance workflows; ordinary
/// interactive queries should use [`SearchRequest`] pagination.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SearchAllRequest {
    pub query: QueryNode,
    /// Optional caller-owned routing key. Reserved: it does not narrow shard
    /// fan-out while writes cannot carry it, because writes place every
    /// document by `external_id`; a search with `routing_key` returns the same
    /// hits and `total` as the same search without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<Vec<SortSpec>>,
}

/// Complete matching id set returned by `search:all` from one local read-lock
/// snapshot, or from one snapshot per routed shard (there is intentionally no
/// cross-shard transaction).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SearchAllResponse {
    pub external_ids: Vec<String>,
    pub total: u64,
    pub took_ms: u64,
    pub took_us: u64,
}

// ---------------------------------------------------------------------------
// Batch search
// ---------------------------------------------------------------------------

/// Maximum number of items accepted in one [`BatchSearchRequest`]. Doubles
/// as the concurrent fan-out bound for `POST /collections:search`; a
/// request with more items than this is rejected with 400 before any
/// per-item work starts.
pub const MAX_BATCH_SEARCH_SIZE: usize = 32;

/// `POST /collections:search` body — an msearch-style batch of independent
/// `(collection, SearchRequest)` items executed with server-side
/// concurrent fan-out. `collections:search` is one literal path segment
/// (AIP-136 custom-method syntax), so it never collides with
/// `/collections/{collection_id}`.
///
/// Each item carries its own full [`SearchRequest`] — `limit`, `sort`,
/// `cursor`, `collapse`, `routing_key`, and `track_total` may all differ
/// per item. There is no cross-collection ranking or merged pagination:
/// results, and cursors, stay independent per item.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BatchSearchRequest {
    /// At most [`MAX_BATCH_SEARCH_SIZE`] items; a longer batch is rejected
    /// with 400 before any item runs.
    pub searches: Vec<BatchSearchItem>,
}

/// One item of a [`BatchSearchRequest`]. Flattened on the wire, so an item
/// looks like `{"collection": "...", "query": {...}, "limit": 20, ...}` —
/// the same fields `POST /collections/{id}/search` accepts, plus the
/// target `collection`. An unknown field next to the flattened SearchRequest
/// fields is rejected with an error that names it.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct BatchSearchItem {
    pub collection: String,
    #[serde(flatten)]
    pub request: SearchRequest,
}

impl<'de> Deserialize<'de> for BatchSearchItem {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let mut map = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;
        let collection = match map.remove("collection") {
            Some(serde_json::Value::String(name)) => name,
            Some(_) => return Err(serde::de::Error::custom("`collection` must be a string")),
            None => return Err(serde::de::Error::missing_field("collection")),
        };
        let request = serde_json::from_value::<SearchRequest>(serde_json::Value::Object(map))
            .map_err(serde::de::Error::custom)?;
        Ok(Self {
            collection,
            request,
        })
    }
}

/// `POST /collections:search` response: one [`BatchSearchResult`] per
/// request item, in the same order and with the same length as
/// `searches`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BatchSearchResponse {
    pub results: Vec<BatchSearchResult>,
}

/// One batch-item outcome, tagged by `status`. A per-item failure (for
/// example an unknown collection) never fails the whole batch: the
/// batch-level HTTP status stays 200 and the failure is reported here as
/// `{"status":"error","code":"collection_not_found","message":"..."}`
/// alongside `{"status":"ok","response":{...}}` siblings.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum BatchSearchResult {
    Ok { response: SearchResponse },
    Error { code: String, message: String },
}

// ---------------------------------------------------------------------------
// Duplicates
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct DuplicatesRequest {
    pub field: String,
    #[serde(default = "default_min_group_size")]
    pub min_group_size: u32,
    #[serde(default = "default_dup_limit")]
    pub limit: u32,
    #[serde(default)]
    pub offset: u32,
}

pub(super) fn default_min_group_size() -> u32 {
    2
}

fn default_dup_limit() -> u32 {
    100
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct DuplicateGroup {
    pub value: serde_json::Value,
    pub external_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct DuplicatesResponse {
    pub groups: Vec<DuplicateGroup>,
    pub truncated: bool,
    pub took_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::query::QueryNode;

    #[test]
    fn search_request_without_scoring_and_filter_roundtrips_without_new_keys() {
        let req: SearchRequest =
            serde_json::from_str(r#"{"query":{"term":{"field":"tags","value":"rust"}}}"#)
                .expect("query-only SearchRequest must parse");
        assert!(req.scoring.is_none());
        assert!(req.filter.is_none());
        let value = serde_json::to_value(&req).expect("serialize");
        let obj = value.as_object().expect("object");
        assert!(!obj.contains_key("scoring"));
        assert!(!obj.contains_key("filter"));
    }

    #[test]
    fn search_request_without_query_parses() {
        let req: SearchRequest =
            serde_json::from_str(r#"{"limit":5}"#).expect("body without query must parse");
        assert!(req.query.is_none());
        assert_eq!(req.limit, 5);
        assert!(matches!(req.legacy_query(), Err(SearchRequestError)));
        assert_eq!(SearchRequestError.to_string(), "query is required");
    }

    #[test]
    fn search_request_with_query_parses_as_before() {
        let req: SearchRequest =
            serde_json::from_str(r#"{"query":{"term":{"field":"title","value":"a"}}}"#)
                .expect("SearchRequest with query must parse");
        assert!(req.query.is_some());
        assert!(req.legacy_query().is_ok());
    }

    #[test]
    fn search_request_serialization_omits_absent_query() {
        let absent = SearchRequest {
            query: None,
            ..serde_json::from_str(r#"{"limit":5}"#).expect("parse")
        };
        let value = serde_json::to_value(&absent).expect("serialize");
        assert!(!value.as_object().expect("object").contains_key("query"));

        let present: SearchRequest =
            serde_json::from_str(r#"{"query":{"term":{"field":"title","value":"a"}}}"#)
                .expect("parse");
        let value = serde_json::to_value(&present).expect("serialize");
        assert!(value.as_object().expect("object").contains_key("query"));
    }

    #[test]
    fn search_request_parses_scoring_and_filter() {
        let req: SearchRequest = serde_json::from_str(
            r#"{"query":{"term":{"field":"tags","value":"rust"}},"scoring":{"match":{"field":"bio","text":"engineer"}},"filter":{"term":{"field":"tags","value":"rust"}}}"#,
        )
        .expect("SearchRequest with scoring and filter must parse");
        assert!(matches!(req.scoring, Some(QueryNode::Match(_))));
        assert!(matches!(req.filter, Some(QueryNode::Term(_))));
        let value = serde_json::to_value(&req).expect("serialize");
        let obj = value.as_object().expect("object");
        assert!(obj.contains_key("scoring"));
        assert!(obj.contains_key("filter"));
    }

    #[test]
    fn search_request_filter_key_is_not_dropped() {
        let req: SearchRequest = serde_json::from_str(
            r#"{"query":{"term":{"field":"a","value":"b"}},"filter":{"term":{"field":"a","value":"b"}}}"#,
        )
        .expect("SearchRequest with filter must parse");
        assert!(req.filter.is_some());
    }

    #[test]
    fn track_total_wire_forms() {
        let parse = |s: &str| serde_json::from_str::<TrackTotal>(s).expect(s);
        assert_eq!(parse(r#"{"mode":"none"}"#), TrackTotal::None);
        assert_eq!(
            parse(r#"{"mode":"up_to","limit":50}"#),
            TrackTotal::UpTo { limit: 50 }
        );
        assert_eq!(parse(r#"{"mode":"exact"}"#), TrackTotal::Exact);
        assert_eq!(parse("true"), TrackTotal::Exact);
        assert_eq!(parse("false"), TrackTotal::None);
    }

    #[test]
    fn track_total_default_is_up_to_10000_when_omitted() {
        let req: SearchRequest =
            serde_json::from_str(r#"{"query":{"term":{"field":"tags","value":"rust"}}}"#)
                .expect("query-only SearchRequest must parse");
        assert_eq!(req.track_total, TrackTotal::UpTo { limit: 10_000 });
    }

    #[test]
    fn track_total_rejects_unknown_forms() {
        for bad in [r#"{"mode":"x"}"#, r#""exact""#, "5", r#"{"mode":"up_to"}"#] {
            assert!(
                serde_json::from_str::<TrackTotal>(bad).is_err(),
                "must reject {bad}"
            );
        }
    }

    #[test]
    fn track_total_round_trips() {
        let up_to = TrackTotal::UpTo { limit: 50 };
        let value = serde_json::to_value(up_to).expect("serialize");
        assert_eq!(value, serde_json::json!({"mode":"up_to","limit":50}));
        let back: TrackTotal = serde_json::from_value(value).expect("parse back");
        assert_eq!(back, up_to);
        assert_eq!(
            serde_json::to_value(TrackTotal::Exact).expect("serialize"),
            serde_json::json!({"mode":"exact"})
        );
    }

    #[test]
    fn track_total_is_exact_only_for_exact() {
        assert!(TrackTotal::Exact.is_exact());
        assert!(!TrackTotal::None.is_exact());
        assert!(!TrackTotal::UpTo { limit: 1 }.is_exact());
    }

    #[test]
    fn search_hit_score_null_and_missing_parse_to_none() {
        let null: SearchHit = serde_json::from_str(r#"{"external_id":"a","score":null}"#).unwrap();
        assert_eq!(null.score, None);
        let missing: SearchHit = serde_json::from_str(r#"{"external_id":"a"}"#).unwrap();
        assert_eq!(missing.score, None);
        let scored = serde_json::to_string(&SearchHit {
            external_id: "a".into(),
            score: Some(1.5),
        })
        .unwrap();
        assert_eq!(scored, r#"{"external_id":"a","score":1.5}"#);
        // Negative control: `None` must write `null`, never skip the key.
        let none = serde_json::to_string(&SearchHit {
            external_id: "a".into(),
            score: None,
        })
        .unwrap();
        assert_eq!(none, r#"{"external_id":"a","score":null}"#);
    }

    #[test]
    fn total_exact_is_eq() {
        assert_eq!(
            TotalHits::from_count(3, TrackTotal::Exact, true),
            Some(TotalHits {
                value: "3".into(),
                relation: TotalRelation::Eq
            })
        );
    }

    #[test]
    fn total_up_to_past_bound_is_gte() {
        // Negative control: this fails if the code reports `Eq` past the bound.
        assert_eq!(
            TotalHits::from_count(5, TrackTotal::UpTo { limit: 2 }, true),
            Some(TotalHits {
                value: "2".into(),
                relation: TotalRelation::Gte
            })
        );
    }

    #[test]
    fn total_up_to_within_bound_follows_complete() {
        assert_eq!(
            TotalHits::from_count(3, TrackTotal::UpTo { limit: 10 }, true),
            Some(TotalHits {
                value: "3".into(),
                relation: TotalRelation::Eq
            })
        );
        assert_eq!(
            TotalHits::from_count(3, TrackTotal::UpTo { limit: 10 }, false),
            Some(TotalHits {
                value: "3".into(),
                relation: TotalRelation::Gte
            })
        );
    }

    #[test]
    fn total_none_is_null() {
        assert_eq!(TotalHits::from_count(7, TrackTotal::None, true), None);
        let resp = SearchResponse {
            hits: vec![],
            total: 7,
            cursor: None,
            took_ms: 0,
            took_us: 0,
            total_hits: None,
        };
        let value = serde_json::to_value(&resp).expect("serialize");
        let obj = value.as_object().expect("object");
        assert_eq!(obj.get("total_hits"), Some(&serde_json::Value::Null));
        assert_eq!(value["total"], serde_json::json!(7));
    }

    #[test]
    fn total_above_2_pow_53_is_string() {
        let hits = TotalHits {
            value: "9007199254740993".into(),
            relation: TotalRelation::Eq,
        };
        assert_eq!(
            serde_json::to_string(&hits).expect("serialize"),
            r#"{"value":"9007199254740993","relation":"eq"}"#
        );
        let exact = TotalHits::from_count(9_007_199_254_740_993, TrackTotal::Exact, true)
            .expect("exact count");
        assert_eq!(exact.value, "9007199254740993");
    }

    #[test]
    fn total_hits_missing_key_parses() {
        let resp: SearchResponse =
            serde_json::from_str(r#"{"hits":[],"total":0,"took_ms":0}"#).expect("parse");
        assert_eq!(resp.total_hits, None);
    }
}
