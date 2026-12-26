//! Domain API router: the library surface Platform calls (XR-021 CONTRACTS.md R2-01).

use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use ratatoskr_knowledge::{
    AnalysisState, ChannelRecapResultReadError, ChannelRecapRunStore, CollectionTarget, Database,
    FeedbackCategory, HighlightAnchor, RankingPath, ReadState, ReadStateFilter, ResultReaderSecret,
    SearchQuery, UserContentError, add_collection_item, create_collection, create_highlight,
    create_tag, merge_tags, move_collection_item, record_feedback, search_page, set_analysis_state,
    set_favorite, set_read_state, tag_analysis, tag_name,
};

use crate::admin::no_store;
use crate::api_analyses::{analysis, analysis_by_source, analysis_document};
use crate::api_library::{LibraryCommand, collection_items, collections, tags};
use crate::{HybridSearchRetriever, Metrics, QuestionsApi};

const CHANNEL_DIGEST_RESULT_RESPONSE_BYTES: usize = 65_536;

/// Fixed loopback route for one completed Knowledge-owned channel recap.
pub const CHANNEL_DIGEST_RESULT_ROUTE: &str = "/internal/channel-digest-results/{analysis_id}";

/// Shared state behind every API route.
#[derive(Debug, Clone)]
pub(crate) struct ApiState {
    pub(crate) database: Database,
    metrics: Arc<Metrics>,
    retriever: Option<Arc<HybridSearchRetriever>>,
    result_reader_secret: Option<ResultReaderSecret>,
}

/// Builds the loopback API router over storage handles.
///
/// `retriever` is absent when no embeddings credential is configured; the
/// search route then serves the plain lexical path byte-for-byte. The channel
/// digest result route exists only when `result_reader_secret` is configured.
pub fn api_router(
    database: Database,
    metrics: Arc<Metrics>,
    retriever: Option<Arc<HybridSearchRetriever>>,
    result_reader_secret: Option<ResultReaderSecret>,
) -> Router {
    let state = ApiState {
        database,
        metrics,
        retriever,
        result_reader_secret,
    };
    let router = Router::new()
        .route("/internal/search", get(search))
        .route("/internal/analyses/by-source", get(analysis_by_source))
        .route("/internal/analyses/{analysis_id}", get(analysis))
        .route(
            "/internal/analyses/{analysis_id}/document",
            get(analysis_document),
        )
        .route("/internal/user-content/command", post(user_content_command))
        .route("/internal/user-content/collection", get(collection_items))
        .route("/internal/user-content/collections", get(collections))
        .route("/internal/user-content/tags", get(tags));
    let router = if state.result_reader_secret.is_some() {
        router.route(CHANNEL_DIGEST_RESULT_ROUTE, get(channel_digest_result))
    } else {
        router
    };
    router
        .with_state(state)
        .layer(middleware::from_fn(no_store))
}

async fn channel_digest_result(
    axum::extract::State(state): axum::extract::State<ApiState>,
    headers: HeaderMap,
    axum::extract::Path(analysis_id): axum::extract::Path<String>,
) -> Response {
    let Some(secret) = &state.result_reader_secret else {
        return channel_digest_result_failure(
            StatusCode::NOT_FOUND,
            "channel_digest_result_not_found",
        );
    };
    let supplied = headers
        .get(header::AUTHORIZATION)
        .map_or(&[][..], HeaderValue::as_bytes);
    let expected = format!("Bearer {}", secret.expose_secret());
    if !constant_time_equal(supplied, expected.as_bytes()) {
        return channel_digest_result_failure(StatusCode::UNAUTHORIZED, "result_unauthorized");
    }
    let Ok(analysis_id) = uuid::Uuid::parse_str(&analysis_id) else {
        return channel_digest_result_failure(StatusCode::BAD_REQUEST, "invalid_analysis_id");
    };
    match ChannelRecapRunStore::new(&state.database)
        .read_completed_result(analysis_id)
        .await
    {
        Ok(projection) => {
            let value = serde_json::json!({
                "analysis_id": projection.analysis_id,
                "result_digest": {
                    "algorithm": "sha256",
                    "hex": projection.result_digest_hex,
                },
                "recap": projection.recap,
            });
            match serde_json::to_vec(&value) {
                Ok(body) if body.len() <= CHANNEL_DIGEST_RESULT_RESPONSE_BYTES => (
                    StatusCode::OK,
                    [(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("application/json"),
                    )],
                    body,
                )
                    .into_response(),
                _ => {
                    tracing::warn!(
                        route = "channel_digest_result",
                        class = "response_integrity"
                    );
                    channel_digest_result_failure(
                        StatusCode::BAD_GATEWAY,
                        "channel_digest_result_integrity",
                    )
                }
            }
        }
        Err(ChannelRecapResultReadError::NotFound) => {
            channel_digest_result_failure(StatusCode::NOT_FOUND, "channel_digest_result_not_found")
        }
        Err(ChannelRecapResultReadError::Integrity) => {
            tracing::warn!(route = "channel_digest_result", class = "stored_integrity");
            channel_digest_result_failure(
                StatusCode::BAD_GATEWAY,
                "channel_digest_result_integrity",
            )
        }
        Err(ChannelRecapResultReadError::Persistence(_)) => {
            tracing::warn!(
                route = "channel_digest_result",
                class = "storage_unavailable"
            );
            channel_digest_result_failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "channel_digest_result_unavailable",
            )
        }
        Err(_) => {
            tracing::warn!(route = "channel_digest_result", class = "read_unavailable");
            channel_digest_result_failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "channel_digest_result_unavailable",
            )
        }
    }
}

fn constant_time_equal(left: &[u8], right: &[u8]) -> bool {
    let length = left.len().max(right.len());
    let left_bytes = left.iter().copied().chain(std::iter::repeat(0));
    let right_bytes = right.iter().copied().chain(std::iter::repeat(0));
    let difference = left_bytes
        .zip(right_bytes)
        .take(length)
        .fold(left.len() ^ right.len(), |difference, (left, right)| {
            difference | usize::from(left ^ right)
        });
    difference == 0
}

fn channel_digest_result_failure(status: StatusCode, code: &'static str) -> Response {
    json_response(status, &serde_json::json!({"error": code}))
}

/// Builds the route of the capability document, which says what the API listener serves now.
pub fn capabilities_router(questions: &QuestionsApi) -> Router {
    let mut capabilities = vec!["library.search", "library.read_state"];
    if questions.takes_questions() {
        capabilities.push("library.ask");
    }
    let document = serde_json::json!({"service": "knowledge", "capabilities": capabilities});
    Router::new()
        .route("/v1/capabilities", get(async move || Json(document)))
        .layer(middleware::from_fn(no_store))
}

/// Largest permitted page size when the request omits `limit`.
const DEFAULT_SEARCH_LIMIT: i64 = 25;

/// Parsed `/internal/search` query parameters.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchParams {
    tenant: Option<String>,
    q: Option<String>,
    read_state: Option<ReadStateFilter>,
    tag_id: Option<uuid::Uuid>,
    limit: Option<i64>,
    offset: Option<i64>,
}

async fn search(
    axum::extract::State(state): axum::extract::State<ApiState>,
    params: Result<axum::extract::Query<SearchParams>, QueryRejection>,
) -> Response {
    let Ok(axum::extract::Query(params)) = params else {
        return bad_request("invalid_parameters");
    };
    let Some(tenant) = params.tenant else {
        return bad_request("missing_tenant");
    };
    let Ok(mut query) = SearchQuery::new(
        tenant,
        params.q.unwrap_or_default(),
        params.limit.unwrap_or(DEFAULT_SEARCH_LIMIT),
        params.offset.unwrap_or(0),
    ) else {
        return bad_request("invalid_parameters");
    };
    if let Some(read_state) = params.read_state {
        query = query.with_read_state(read_state);
    }
    if let Some(tag_id) = params.tag_id {
        query = query.with_tag(tag_id);
    }
    let blank = query.raw_query().trim().is_empty();
    let served = if let (Some(retriever), false) = (&state.retriever, blank) {
        retriever
            .page(state.database.pool(), &query)
            .await
            .inspect(|(_, path)| state.metrics.record_ranking_path(*path))
            .map(|(page, _)| page)
    } else {
        let path = if blank {
            RankingPath::BrowseRecent
        } else {
            RankingPath::LexicalOnly
        };
        search_page(state.database.pool(), &query)
            .await
            .inspect(|_| state.metrics.record_ranking_path(path))
    };
    match served {
        Ok(page) => match serde_json::to_value(&page) {
            Ok(value) => json_response(StatusCode::OK, &value),
            Err(_) => search_failed(),
        },
        Err(_) => search_failed(),
    }
}

/// Every command of the one command route.
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum Command {
    Library(LibraryCommand),
    Content(UserContentCommand),
}

#[derive(serde::Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
enum UserContentCommand {
    CreateTag {
        tenant: String,
        name: String,
    },
    MergeTags {
        tenant: String,
        source_tag_id: uuid::Uuid,
        destination_tag_id: uuid::Uuid,
    },
    TagAnalysis {
        tenant: String,
        tag_id: uuid::Uuid,
        output_id: uuid::Uuid,
    },
    CreateCollection {
        tenant: String,
        name: String,
    },
    AddCollectionItem {
        tenant: String,
        collection_id: uuid::Uuid,
        target: CollectionTarget,
        position: Option<u32>,
    },
    MoveCollectionItem {
        tenant: String,
        collection_id: uuid::Uuid,
        target: CollectionTarget,
        destination: u32,
    },
    SetAnalysisState {
        tenant: String,
        output_id: uuid::Uuid,
        state: AnalysisState,
    },
    SetReadState {
        tenant: String,
        output_id: uuid::Uuid,
        read_state: ReadState,
    },
    SetFavorite {
        tenant: String,
        output_id: uuid::Uuid,
        favorite: bool,
    },
    RecordFeedback {
        tenant: String,
        output_id: uuid::Uuid,
        category: FeedbackCategory,
        detail: Option<String>,
    },
    CreateHighlight {
        tenant: String,
        document: ratatoskr_document_contracts::Document,
        anchor: HighlightAnchor,
    },
}

async fn user_content_command(
    axum::extract::State(state): axum::extract::State<ApiState>,
    command: Result<Json<Command>, JsonRejection>,
) -> Response {
    let Ok(Json(command)) = command else {
        return bad_request("invalid_json");
    };
    user_content_response(match command {
        Command::Library(command) => command.run(state.database.pool()).await,
        Command::Content(command) => run_content_command(&state, command).await,
    })
}

async fn run_content_command(
    state: &ApiState,
    command: UserContentCommand,
) -> Result<serde_json::Value, UserContentError> {
    let pool = state.database.pool();
    match command {
        UserContentCommand::CreateTag { tenant, name } => match tag_name(&name) {
            Ok(name) => create_tag(pool, &tenant, name)
                .await
                .map(|id| serde_json::json!({"tag_id": id})),
            Err(error) => Err(error),
        },
        UserContentCommand::MergeTags {
            tenant,
            source_tag_id,
            destination_tag_id,
        } => merge_tags(pool, &tenant, source_tag_id, destination_tag_id)
            .await
            .map(|()| serde_json::json!({})),
        UserContentCommand::TagAnalysis {
            tenant,
            tag_id,
            output_id,
        } => tag_analysis(pool, &tenant, tag_id, output_id)
            .await
            .map(|()| serde_json::json!({})),
        UserContentCommand::CreateCollection { tenant, name } => {
            create_collection(pool, &tenant, &name)
                .await
                .map(|id| serde_json::json!({"collection_id": id}))
        }
        UserContentCommand::AddCollectionItem {
            tenant,
            collection_id,
            target,
            position,
        } => add_collection_item(pool, &tenant, collection_id, target, position)
            .await
            .map(|item| serde_json::json!({"item": item})),
        UserContentCommand::MoveCollectionItem {
            tenant,
            collection_id,
            target,
            destination,
        } => move_collection_item(pool, &tenant, collection_id, target, destination)
            .await
            .map(|()| serde_json::json!({})),
        UserContentCommand::SetAnalysisState {
            tenant,
            output_id,
            state: analysis_state,
        } => set_analysis_state(pool, &tenant, output_id, analysis_state)
            .await
            .map(|state| serde_json::json!({"state": state})),
        UserContentCommand::SetReadState {
            tenant,
            output_id,
            read_state,
        } => read_state_response(&state.database, &tenant, output_id, read_state).await,
        UserContentCommand::SetFavorite {
            tenant,
            output_id,
            favorite,
        } => set_favorite(pool, &tenant, output_id, favorite)
            .await
            .map(|favorite| serde_json::json!({"favorite": favorite})),
        UserContentCommand::RecordFeedback {
            tenant,
            output_id,
            category,
            detail,
        } => record_feedback(pool, &tenant, output_id, category, detail.as_deref())
            .await
            .map(|id| serde_json::json!({"feedback_id": id})),
        UserContentCommand::CreateHighlight {
            tenant,
            document,
            anchor,
        } => create_highlight(pool, &tenant, &document, anchor)
            .await
            .map(|id| serde_json::json!({"highlight_id": id})),
    }
}

async fn read_state_response(
    database: &Database,
    tenant: &str,
    output_id: uuid::Uuid,
    read_state: ReadState,
) -> Result<serde_json::Value, UserContentError> {
    set_read_state(database.pool(), tenant, output_id, read_state)
        .await
        .map(|read_state| serde_json::json!({"read_state": read_state}))
}

pub(crate) fn user_content_response(
    result: Result<serde_json::Value, UserContentError>,
) -> Response {
    match result {
        Ok(value) => json_response(StatusCode::OK, &value),
        Err(UserContentError::Invalid) => bad_request("invalid_user_content"),
        Err(UserContentError::Conflict) => json_response(
            StatusCode::CONFLICT,
            &serde_json::json!({"error":"user_content_conflict"}),
        ),
        Err(UserContentError::NotFound) => json_response(
            StatusCode::NOT_FOUND,
            &serde_json::json!({"error":"user_content_not_found"}),
        ),
        Err(_) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &serde_json::json!({"error":"user_content_unavailable"}),
        ),
    }
}

pub(crate) fn bad_request(code: &'static str) -> Response {
    json_response(
        StatusCode::BAD_REQUEST,
        &serde_json::json!({ "error": code }),
    )
}

fn search_failed() -> Response {
    json_response(
        StatusCode::INTERNAL_SERVER_ERROR,
        &serde_json::json!({ "error": "search_unavailable" }),
    )
}

pub(crate) fn json_response(status: StatusCode, value: &serde_json::Value) -> Response {
    (
        status,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        value.to_string(),
    )
        .into_response()
}
