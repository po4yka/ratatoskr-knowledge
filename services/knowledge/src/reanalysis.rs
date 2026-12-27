//! The route that takes the repeat of an analysis, and the worker that makes it.

use std::sync::Arc;

use axum::extract::State;
use axum::extract::rejection::JsonRejection;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::post;
use axum::{Json, Router, middleware};
use ratatoskr_knowledge::{Database, LlmProvider, Reanalyses, ReanalysisError, ReanalysisWorker};
use ratatoskr_service_runtime::{BoxError, Supervisor};
use uuid::Uuid;

use crate::admin::no_store;
use crate::api::{bad_request, json_response};
use crate::ingest::IngestContext;

#[derive(Debug, Clone)]
struct ReanalysisState {
    database: Database,
    works: bool,
}

/// Builds the route of the API listener that has an item of the library analysed again.
///
/// `works` says whether this process makes analyses. Without it the route takes no request, because the
/// operation of the user would never end.
pub fn reanalysis_router(database: Database, works: bool) -> Router {
    Router::new()
        .route("/internal/library/reanalyses", post(request))
        .with_state(ReanalysisState { database, works })
        .layer(middleware::from_fn(no_store))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReanalysisRequest {
    tenant: String,
    analysis_id: Uuid,
    operation_id: Uuid,
}

async fn request(
    State(state): State<ReanalysisState>,
    body: Result<Json<ReanalysisRequest>, JsonRejection>,
) -> Response {
    let Ok(Json(request)) = body else {
        return bad_request("invalid_request");
    };
    if !state.works {
        return failure(StatusCode::SERVICE_UNAVAILABLE, "library_unavailable");
    }
    let asked = Reanalyses::new(&state.database)
        .request(&request.tenant, request.analysis_id, request.operation_id)
        .await;
    match asked {
        // The caller waits for this operation. It is another one when a repeat was open already.
        Ok(operation_id) => json_response(
            StatusCode::ACCEPTED,
            &serde_json::json!({"operation_id": operation_id}),
        ),
        Err(ReanalysisError::NotFound) => failure(StatusCode::NOT_FOUND, "analysis_not_found"),
        Err(_) => {
            tracing::warn!(route = "library_reanalysis", class = "library_unavailable");
            failure(StatusCode::SERVICE_UNAVAILABLE, "library_unavailable")
        }
    }
}

fn failure(status: StatusCode, code: &'static str) -> Response {
    json_response(status, &serde_json::json!({"error": code}))
}

/// Makes the repeats that are due, one at a time, until the shutdown.
///
/// Its component is always ready: a repeat that fails is no fault of the process.
pub(crate) fn repeat_analyses<P: LlmProvider + 'static>(
    workers: &mut Supervisor,
    context: Arc<IngestContext<P>>,
) {
    workers.spawn("reanalyses", move |attempt| {
        let context = Arc::clone(&context);
        async move {
            attempt.component.ready();
            let worker = ReanalysisWorker::new(
                &context.database,
                &*context.provider,
                &context.blobs,
                context.config.limits.context_characters,
                context.provider_timeout(),
            );
            // The shutdown is seen between two repeats, so one that runs is finished.
            while !attempt.shutdown.is_cancelled() {
                if !worker.step().await? {
                    let pause = tokio::time::sleep(context.deferred_poll);
                    attempt.shutdown.run_until_cancelled(pause).await;
                }
            }
            Ok::<(), BoxError>(())
        }
    });
}
