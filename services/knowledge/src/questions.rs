//! The library questions: their routes on the API listener and their background work.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};
use axum::routing::{get, post};
use axum::{Json, Router, middleware};
use ratatoskr_knowledge::{
    ChunkPolicy, Config, Database, EmbeddingProvider, LibraryFamily, NewQuestion, PassageFinder,
    QUESTION_PAGE, QuestionCursor, QuestionError, QuestionWorker, Questions, RateLimiter,
};
use ratatoskr_service_runtime::{BoxError, Supervisor};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::admin::no_store;
use crate::api::{bad_request, json_response};
use crate::provider_runtime::{ProviderRuntimeError, openrouter_provider};

/// The largest body of a question: 1000 characters of up to 4 bytes, escaped or not, and the rest.
const BODY_BYTES: usize = 16_384;

/// The wait between two looks for old questions.
const CLEANUP_INTERVAL: Duration = Duration::from_hours(1);

/// What the question routes need.
#[derive(Debug, Clone)]
pub struct QuestionsApi {
    questions: Questions,
    /// Wakes the worker, or nothing when this process answers no questions.
    wake: Option<Arc<Notify>>,
}

impl QuestionsApi {
    /// The routes over `database`. Without `wake` they read and delete, and take no question.
    #[must_use]
    pub fn new(database: &Database, wake: Option<Arc<Notify>>) -> Self {
        Self {
            questions: Questions::new(database),
            wake,
        }
    }

    /// Whether this process takes questions.
    pub(crate) const fn takes_questions(&self) -> bool {
        self.wake.is_some()
    }
}

/// Builds the question routes of the API listener.
pub fn questions_router(api: QuestionsApi) -> Router {
    Router::new()
        .route("/internal/questions", post(ask).get(list))
        .route(
            "/internal/questions/{question_id}",
            get(read).delete(delete),
        )
        .with_state(api)
        .layer(DefaultBodyLimit::max(BODY_BYTES))
        .layer(middleware::from_fn(no_store))
}

/// Starts the worker when questions are enabled, and the deletion of the old ones when they
/// have a retention time. Returns the signal that wakes the worker.
///
/// # Errors
///
/// Returns [`ProviderRuntimeError`] when the configured provider or the chunk policy is invalid.
pub fn spawn_questions<E: EmbeddingProvider + 'static>(
    background: &mut Supervisor,
    config: &Config,
    database: &Database,
    limiter: Arc<RateLimiter>,
    embeddings: Option<E>,
) -> Result<Option<Arc<Notify>>, ProviderRuntimeError> {
    if let Some(days) = config.questions.retention_days {
        let old = Questions::new(database);
        background.spawn("question_cleanup", move |attempt| {
            let old = old.clone();
            async move {
                attempt.component.ready();
                attempt
                    .shutdown
                    .run_until_cancelled(delete_forever(&old, days))
                    .await
                    .unwrap_or(Ok(()))
            }
        });
    }
    if !config.questions.enabled {
        return Ok(None);
    }
    let policy = ChunkPolicy::new(
        config.limits.chunk_target_characters,
        config.limits.chunk_overlap_characters,
    )
    .map_err(|_| ProviderRuntimeError)?;
    let wake = Arc::new(Notify::new());
    let worker = Arc::new(QuestionWorker::new(
        database.clone(),
        *openrouter_provider(config, database, limiter)?,
        PassageFinder::new(database.clone(), embeddings, policy),
        Duration::from_millis(config.limits.provider_timeout_ms),
        Arc::clone(&wake),
    ));
    background.spawn("questions", move |attempt| {
        let worker = Arc::clone(&worker);
        async move {
            attempt.component.ready();
            match attempt.shutdown.run_until_cancelled(worker.run()).await {
                Some(ended) => ended.map_err(BoxError::from),
                None => Ok(()),
            }
        }
    });
    Ok(Some(wake))
}

async fn delete_forever(questions: &Questions, days: u16) -> Result<(), BoxError> {
    loop {
        questions.delete_old(days).await?;
        tokio::time::sleep(CLEANUP_INTERVAL).await;
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AskBody {
    tenant: String,
    question_id: Uuid,
    question: String,
    #[serde(default)]
    families: Vec<LibraryFamily>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TenantParams {
    tenant: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ListParams {
    tenant: String,
    limit: Option<i64>,
    cursor: Option<String>,
}

async fn ask(
    State(api): State<QuestionsApi>,
    body: Result<Json<AskBody>, JsonRejection>,
) -> Response {
    let Some(wake) = &api.wake else {
        return unavailable();
    };
    let Ok(Json(body)) = body else {
        return bad_request("invalid_parameters");
    };
    if body.tenant.is_empty() {
        return bad_request("invalid_parameters");
    }
    let asked = api
        .questions
        .ask(&NewQuestion {
            question_id: body.question_id,
            tenant_ref: body.tenant,
            question: body.question,
            families: body.families,
        })
        .await;
    if asked.is_ok() {
        wake.notify_one();
    }
    respond(StatusCode::ACCEPTED, asked)
}

async fn list(
    State(api): State<QuestionsApi>,
    params: Result<Query<ListParams>, QueryRejection>,
) -> Response {
    let Ok(Query(params)) = params else {
        return bad_request("invalid_parameters");
    };
    let after = params.cursor.as_deref().map(QuestionCursor::parse);
    if after == Some(None) {
        return bad_request("invalid_parameters");
    }
    let limit = params.limit.unwrap_or(QUESTION_PAGE);
    match api
        .questions
        .list(&params.tenant, limit, after.flatten())
        .await
    {
        Err(QuestionError::Invalid) => bad_request("invalid_parameters"),
        page => respond(StatusCode::OK, page),
    }
}

async fn read(
    State(api): State<QuestionsApi>,
    id: Result<Path<Uuid>, PathRejection>,
    params: Result<Query<TenantParams>, QueryRejection>,
) -> Response {
    let (Ok(Path(id)), Ok(Query(params))) = (id, params) else {
        return bad_request("invalid_parameters");
    };
    respond(StatusCode::OK, api.questions.read(&params.tenant, id).await)
}

async fn delete(
    State(api): State<QuestionsApi>,
    id: Result<Path<Uuid>, PathRejection>,
    params: Result<Query<TenantParams>, QueryRejection>,
) -> Response {
    let (Ok(Path(id)), Ok(Query(params))) = (id, params) else {
        return bad_request("invalid_parameters");
    };
    match api.questions.delete(&params.tenant, id).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(_) => unavailable(),
    }
}

fn respond<T: serde::Serialize>(status: StatusCode, view: Result<T, QuestionError>) -> Response {
    let (status, code) = match view.map(serde_json::to_value) {
        Ok(Ok(body)) => return json_response(status, &body),
        Err(QuestionError::Invalid) => (StatusCode::BAD_REQUEST, "invalid_question"),
        Err(QuestionError::Conflict) => (StatusCode::CONFLICT, "question_conflict"),
        Err(QuestionError::TooMany) => (StatusCode::TOO_MANY_REQUESTS, "too_many_questions"),
        Err(QuestionError::NotFound) => (StatusCode::NOT_FOUND, "question_not_found"),
        Ok(Err(_)) | Err(_) => return unavailable(),
    };
    json_response(status, &serde_json::json!({ "error": code }))
}

fn unavailable() -> Response {
    tracing::warn!(route = "questions", class = "questions_unavailable");
    json_response(
        StatusCode::SERVICE_UNAVAILABLE,
        &serde_json::json!({"error": "questions_unavailable"}),
    )
}
