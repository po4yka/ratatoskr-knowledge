//! The internal routes that remove an item from the library and bring it back.

use axum::extract::State;
use axum::extract::rejection::JsonRejection;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::post;
use axum::{Json, Router, middleware};
use ratatoskr_identifiers::{TenantRef, WireTimestamp};
use ratatoskr_knowledge::{
    BlobStore, Database, LibraryFamily, LibrarySource, RemovalOutcome, bring_back,
    remove_from_library,
};
use uuid::Uuid;

use crate::admin::no_store;
use crate::api::{bad_request, json_response};

/// How far the clock of the caller may be ahead. A removal keeps out what was made before it, so one
/// in the future would also refuse what the user sends again.
const CLOCK_SKEW_SECONDS: i64 = 60;

#[derive(Debug, Clone)]
struct LibraryState {
    database: Database,
    blobs: BlobStore,
}

/// Builds the routes of the API listener that remove a source from the library and let it in again.
///
/// Edge owns the operation of the user and repeats a removal until it succeeds.
pub fn library_router(database: Database, blobs: BlobStore) -> Router {
    Router::new()
        .route("/internal/library/removals", post(remove))
        .route("/internal/library/returns", post(give_back))
        .with_state(LibraryState { database, blobs })
        .layer(middleware::from_fn(no_store))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Removal {
    tenant: String,
    family: LibraryFamily,
    source_id: Uuid,
    requested_at: WireTimestamp,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Return {
    tenant: String,
    family: LibraryFamily,
    source_id: Uuid,
}

async fn remove(
    State(state): State<LibraryState>,
    body: Result<Json<Removal>, JsonRejection>,
) -> Response {
    let Ok(Json(removal)) = body else {
        return bad_request("invalid_request");
    };
    if removal.tenant.parse::<TenantRef>().is_err() {
        return bad_request("invalid_tenant");
    }
    let now = WireTimestamp::now().as_jiff().as_second();
    if removal.requested_at.as_jiff().as_second() - now > CLOCK_SKEW_SECONDS {
        return bad_request("invalid_requested_at");
    }
    let source = LibrarySource {
        tenant_ref: &removal.tenant,
        family: removal.family,
        source_id: removal.source_id,
    };
    let removed =
        remove_from_library(&state.database, &state.blobs, &source, removal.requested_at).await;
    match removed {
        Ok(RemovalOutcome::Removed) => done("removed"),
        Ok(RemovalOutcome::Kept) => done("kept"),
        Err(_) => unavailable("library_removal"),
    }
}

async fn give_back(
    State(state): State<LibraryState>,
    body: Result<Json<Return>, JsonRejection>,
) -> Response {
    let Ok(Json(request)) = body else {
        return bad_request("invalid_request");
    };
    if request.family == LibraryFamily::Article {
        return bad_request("invalid_family");
    }
    let source = LibrarySource {
        tenant_ref: &request.tenant,
        family: request.family,
        source_id: request.source_id,
    };
    match bring_back(&state.database, &source).await {
        Ok(true) => done("returned"),
        Ok(false) => failure(StatusCode::NOT_FOUND, "source_not_removed"),
        Err(_) => unavailable("library_return"),
    }
}

fn done(state: &'static str) -> Response {
    json_response(StatusCode::OK, &serde_json::json!({"state": state}))
}

fn failure(status: StatusCode, code: &'static str) -> Response {
    json_response(status, &serde_json::json!({"error": code}))
}

fn unavailable(route: &'static str) -> Response {
    tracing::warn!(route, class = "library_unavailable");
    failure(StatusCode::SERVICE_UNAVAILABLE, "library_unavailable")
}
