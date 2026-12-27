//! The internal routes that return one accepted analysis and the document it was made from.

use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use ratatoskr_knowledge::{
    AnalysisReadError, SourceFamily, read_analysis, read_analysis_document, read_source_analysis,
};

use crate::api::{ApiState, bad_request, json_response};

/// The largest body of the analysis route. The result contracts keep every result far below it.
const ANALYSIS_RESPONSE_BYTES: usize = 262_144;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AnalysisParams {
    tenant: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DocumentParams {
    tenant: Option<String>,
    offset: Option<usize>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceParams {
    tenant: Option<String>,
    family: Option<String>,
    source_id: Option<String>,
}

pub(crate) async fn analysis_by_source(
    State(state): State<ApiState>,
    params: Result<Query<SourceParams>, QueryRejection>,
) -> Response {
    let Ok(Query(params)) = params else {
        return bad_request("invalid_parameters");
    };
    let Some(tenant) = params.tenant else {
        return bad_request("missing_tenant");
    };
    let Some(family) = params.family.as_deref().and_then(SourceFamily::parse) else {
        return bad_request("invalid_family");
    };
    let source_id = params.source_id.as_deref().map(uuid::Uuid::parse_str);
    let Some(Ok(source_id)) = source_id else {
        return bad_request("invalid_source_id");
    };
    let served = read_source_analysis(&state.database, &tenant, family, source_id).await;
    respond(served, ANALYSIS_RESPONSE_BYTES)
}

pub(crate) async fn analysis(
    State(state): State<ApiState>,
    Path(analysis_id): Path<String>,
    params: Result<Query<AnalysisParams>, QueryRejection>,
) -> Response {
    let Ok(Query(params)) = params else {
        return bad_request("invalid_parameters");
    };
    let (tenant, analysis_id) = match identity(params.tenant, &analysis_id) {
        Ok(identity) => identity,
        Err(code) => return bad_request(code),
    };
    let served = read_analysis(&state.database, &tenant, analysis_id).await;
    respond(served, ANALYSIS_RESPONSE_BYTES)
}

pub(crate) async fn analysis_document(
    State(state): State<ApiState>,
    Path(analysis_id): Path<String>,
    params: Result<Query<DocumentParams>, QueryRejection>,
) -> Response {
    let Ok(Query(params)) = params else {
        return bad_request("invalid_parameters");
    };
    let (tenant, analysis_id) = match identity(params.tenant, &analysis_id) {
        Ok(identity) => identity,
        Err(code) => return bad_request(code),
    };
    let offset = params.offset.unwrap_or(0);
    let served = read_analysis_document(&state.database, &tenant, analysis_id, offset).await;
    respond(served, ratatoskr_knowledge::DOCUMENT_PAGE_BYTES)
}

fn identity(
    tenant: Option<String>,
    analysis_id: &str,
) -> Result<(String, uuid::Uuid), &'static str> {
    let tenant = tenant.ok_or("missing_tenant")?;
    let analysis_id = uuid::Uuid::parse_str(analysis_id).map_err(|_| "invalid_analysis_id")?;
    Ok((tenant, analysis_id))
}

fn respond<T: serde::Serialize>(served: Result<T, AnalysisReadError>, limit: usize) -> Response {
    let failure = match served.map(|view| serde_json::to_value(view)) {
        Ok(Ok(body)) if body.to_string().len() <= limit => {
            return json_response(StatusCode::OK, &body);
        }
        Ok(_) => AnalysisReadError::Integrity,
        Err(error) => error,
    };
    let (status, code) = match failure {
        AnalysisReadError::NotFound => (StatusCode::NOT_FOUND, "analysis_not_found"),
        AnalysisReadError::Removed => (StatusCode::NOT_FOUND, "source_removed"),
        AnalysisReadError::Waits => (StatusCode::NOT_FOUND, "analysis_waits"),
        AnalysisReadError::Integrity => (StatusCode::BAD_GATEWAY, "analysis_integrity"),
        _ => (StatusCode::SERVICE_UNAVAILABLE, "analysis_unavailable"),
    };
    if status != StatusCode::NOT_FOUND {
        tracing::warn!(route = "analysis", class = code);
    }
    json_response(status, &serde_json::json!({"error": code}))
}
