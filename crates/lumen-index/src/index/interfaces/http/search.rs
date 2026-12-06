//! Single-collection search: one collection's search and its exhaustive
//! search:all export, and the local search both run on the blocking executor.

use std::sync::Arc;

use anyhow::Result;
use axum::extract::{Extension, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Json;

use crate::access::application::authorization::{AuthContext, Role};
use crate::app::http::{
    api_err::ApiErr,
    app_state::AppState,
    guards::{enforce_read_consistency, read_consistency_from},
};
use crate::shared_kernel::types::search::{
    SearchAllRequest, SearchAllResponse, SearchRequest, SearchResponse, MAX_SEARCH_LIMIT,
    MAX_SEARCH_OFFSET,
};

#[cfg(doc)]
use crate::index::interfaces::http::query_method::collection_id_query_dispatch;

#[utoipa::path(
    post,
    path = "/collections/{collection_id}/search",
    tag = "Query",
    params(("collection_id" = String, Path, description = "Collection namespace")),
    request_body = SearchRequest,
    responses(
        (status = 200, description = "Search hits", body = SearchResponse),
        (status = 400, description = "Invalid request: pagination out of range, scoring set, or filter with query (not supported yet)", body = ApiError)
    )
)]
pub(crate) async fn search(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthContext>,
    headers: HeaderMap,
    Path(collection_id): Path<String>,
    Json(req): Json<SearchRequest>,
) -> Result<Json<SearchResponse>, ApiErr> {
    validate_page_bounds(&req)?;
    validate_scoring_and_filter(&req)?;
    Ok(Json(
        search_core(&state, &auth, &headers, &collection_id, req).await?,
    ))
}

/// Refuse a page larger than the caps before any work starts. Called only by
/// the single-collection search routes (`POST .../search` and its `QUERY`
/// twin). `search_all` and the core search stay uncapped: `search_all` asks
/// for every match, and the shard fan-out sends `offset + limit` to each shard.
pub(super) fn validate_page_bounds(req: &SearchRequest) -> Result<(), ApiErr> {
    if req.limit > MAX_SEARCH_LIMIT {
        return Err(ApiErr::new(
            StatusCode::BAD_REQUEST,
            "invalid_pagination",
            format!(
                "limit {} exceeds the maximum of {MAX_SEARCH_LIMIT}",
                req.limit
            ),
        ));
    }
    if req.offset > MAX_SEARCH_OFFSET {
        return Err(ApiErr::new(
            StatusCode::BAD_REQUEST,
            "invalid_pagination",
            format!(
                "offset {} exceeds the maximum of {MAX_SEARCH_OFFSET}",
                req.offset
            ),
        ));
    }
    Ok(())
}

/// Why a request that sets `scoring` or `filter` is refused, or `None`.
/// `query_present` is true when the legacy `query` is set.
pub(super) fn scoring_filter_refusal(
    query_present: bool,
    has_scoring: bool,
    has_filter: bool,
) -> Option<(&'static str, String)> {
    if !has_scoring && !has_filter {
        return None;
    }
    // faberline/lumen#495: a filter without a query and without scoring is
    // the whole query, and the engine runs it.
    if !query_present && !has_scoring {
        return None;
    }
    let clause = match (has_scoring, has_filter) {
        (true, true) => "scoring and filter",
        (true, false) => "scoring",
        _ => "filter",
    };
    if query_present {
        Some((
            "scoring_filter_with_query",
            format!(
                "{clause} cannot be combined with the legacy query: set either query, or scoring and filter"
            ),
        ))
    } else {
        Some((
            "scoring_filter_not_supported",
            format!("{clause} is not supported yet: the engine does not execute it"),
        ))
    }
}

/// Refuse a request that sets `scoring` or `filter` before any work starts.
/// `query` is optional since #494 (#650), so pass its real presence.
pub(super) fn validate_scoring_and_filter(req: &SearchRequest) -> Result<(), ApiErr> {
    match scoring_filter_refusal(
        req.query.is_some(),
        req.scoring.is_some(),
        req.filter.is_some(),
    ) {
        Some((kind, message)) => Err(ApiErr::new(StatusCode::BAD_REQUEST, kind, message)),
        None => Ok(()),
    }
}

/// Export every matching external id in one explicit full-materialization
/// request. The local engine evaluates the request while holding one read-lock
/// snapshot; routed deployments collect one independently consistent snapshot
/// per shard and intentionally do not claim a cross-shard transaction.
#[utoipa::path(
    post,
    path = "/collections/{collection_id}/search:all",
    tag = "Query",
    params(("collection_id" = String, Path, description = "Collection namespace")),
    request_body = SearchAllRequest,
    responses(
        (status = 200, description = "All matching external ids; materializes the complete result set", body = SearchAllResponse),
        (status = 400, description = "Invalid query or unsupported sort", body = ApiError)
    )
)]
pub(crate) async fn search_all(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthContext>,
    headers: HeaderMap,
    Path(collection_id): Path<String>,
    Json(req): Json<SearchAllRequest>,
) -> Result<Json<SearchAllResponse>, ApiErr> {
    let response = search_core(
        &state,
        &auth,
        &headers,
        &collection_id,
        SearchRequest {
            query: Some(req.query),
            limit: u32::MAX,
            offset: 0,
            cursor: None,
            routing_key: req.routing_key,
            sort: req.sort,
            track_total: lumen_shared_kernel::types::search::TrackTotal::Exact,
            collapse: None,
            scoring: None,
            filter: None,
        },
    )
    .await?;
    Ok(Json(SearchAllResponse {
        external_ids: response
            .hits
            .into_iter()
            .map(|hit| hit.external_id)
            .collect(),
        total: response.total,
        took_ms: response.took_ms,
        took_us: response.took_us,
    }))
}

/// Shared implementation behind `POST /collections/{collection_id}/search`
/// and its `QUERY /collections/{collection_id}` twin
/// ([`collection_id_query_dispatch`], epic #1296 R1: every QUERY endpoint
/// keeps a POST twin — same handler, identical response). Consults
/// `state.routed` first (#1398 R1) — a routed deployment scatters/forwards
/// by ownership; every other deployment falls through to `search_backend`
/// unchanged.
pub(super) async fn search_core(
    state: &AppState,
    auth: &AuthContext,
    headers: &HeaderMap,
    collection_id: &str,
    req: SearchRequest,
) -> Result<SearchResponse, ApiErr> {
    auth.ensure(collection_id, Role::Read).await?;
    let consistency = read_consistency_from(headers);
    enforce_read_consistency(state, consistency)?;
    if let Some(router) = &state.routed {
        return router
            .search(collection_id, req, headers)
            .await
            .map_err(ApiErr::from);
    }
    run_local_search(state, collection_id, req)
        .await
        .map_err(ApiErr::from)
}

/// Runs a local synchronous backend outside the Tokio reactor. Keep this one
/// helper shared by single-search and batch-search handlers so batch items
/// cannot bypass the readiness-preserving boundary.
pub(super) async fn run_local_search(
    state: &AppState,
    collection_id: &str,
    req: SearchRequest,
) -> Result<SearchResponse> {
    let backend = Arc::clone(&state.search_backend);
    let collection_id = collection_id.to_string();
    state
        .search_executor
        .run(move || backend.search(&collection_id, req))
        .await
}

#[cfg(test)]
mod scoring_filter_tests;
