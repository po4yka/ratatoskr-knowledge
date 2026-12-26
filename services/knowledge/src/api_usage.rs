//! The internal route that says what the paid models cost the installation.

use axum::Router;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::middleware;
use axum::response::Response;
use axum::routing::get;
use ratatoskr_knowledge::{MODEL_USAGE_MAX_DAYS, ModelUsage};

use crate::admin::no_store;
use crate::api::{bad_request, json_response};

/// The days of a report when the request omits `days`.
const DEFAULT_DAYS: u16 = 31;

/// Builds the route of the API listener that serves [`ModelUsage`].
///
/// It takes no tenant, because the ledger names none: Edge serves it to the owner of the
/// installation only.
pub fn model_usage_router(usage: ModelUsage) -> Router {
    Router::new()
        .route("/internal/model-usage", get(model_usage))
        .with_state(usage)
        .layer(middleware::from_fn(no_store))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct UsageParams {
    days: Option<u16>,
}

async fn model_usage(
    State(usage): State<ModelUsage>,
    params: Result<Query<UsageParams>, QueryRejection>,
) -> Response {
    let days = params.map(|Query(params)| params.days.unwrap_or(DEFAULT_DAYS));
    let Some(days) = days
        .ok()
        .filter(|days| (1..=MODEL_USAGE_MAX_DAYS).contains(days))
    else {
        return bad_request("invalid_parameters");
    };
    if let Ok(Ok(body)) = usage.read(days).await.map(serde_json::to_value) {
        return json_response(StatusCode::OK, &body);
    }
    tracing::warn!(route = "model_usage", class = "model_usage_unavailable");
    json_response(
        StatusCode::SERVICE_UNAVAILABLE,
        &serde_json::json!({"error": "model_usage_unavailable"}),
    )
}
