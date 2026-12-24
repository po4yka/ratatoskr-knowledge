//! The internal routes that list tags and collections, and the commands that rename and remove them.

use axum::extract::rejection::QueryRejection;
use axum::extract::{Query, State};
use axum::response::Response;
use ratatoskr_knowledge::{
    CollectionTarget, UserContentError, UserContentPage, delete_collection, delete_tag,
    list_collection_items, list_collections, list_tags, remove_collection_item, rename_collection,
    rename_tag, tag_name, untag_analysis,
};
use sqlx::PgPool;
use uuid::Uuid;

use crate::api::{ApiState, bad_request, user_content_response};

/// The page size when the request omits `limit`.
const DEFAULT_LIMIT: i64 = 25;

/// A command that renames or removes. It never changes an analysis.
#[derive(serde::Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub(crate) enum LibraryCommand {
    RenameTag {
        tenant: String,
        tag_id: Uuid,
        name: String,
    },
    DeleteTag {
        tenant: String,
        tag_id: Uuid,
    },
    UntagAnalysis {
        tenant: String,
        tag_id: Uuid,
        output_id: Uuid,
    },
    RenameCollection {
        tenant: String,
        collection_id: Uuid,
        name: String,
    },
    DeleteCollection {
        tenant: String,
        collection_id: Uuid,
    },
    RemoveCollectionItem {
        tenant: String,
        collection_id: Uuid,
        target: CollectionTarget,
    },
}

impl LibraryCommand {
    pub(crate) async fn run(self, pool: &PgPool) -> Result<serde_json::Value, UserContentError> {
        match self {
            Self::RenameTag {
                tenant,
                tag_id,
                name,
            } => rename_tag(pool, &tenant, tag_id, tag_name(&name)?).await,
            Self::DeleteTag { tenant, tag_id } => delete_tag(pool, &tenant, tag_id).await,
            Self::UntagAnalysis {
                tenant,
                tag_id,
                output_id,
            } => untag_analysis(pool, &tenant, tag_id, output_id).await,
            Self::RenameCollection {
                tenant,
                collection_id,
                name,
            } => rename_collection(pool, &tenant, collection_id, &name).await,
            Self::DeleteCollection {
                tenant,
                collection_id,
            } => delete_collection(pool, &tenant, collection_id).await,
            Self::RemoveCollectionItem {
                tenant,
                collection_id,
                target,
            } => remove_collection_item(pool, &tenant, collection_id, target).await,
        }?;
        Ok(serde_json::json!({}))
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ListParams {
    tenant: Option<String>,
    limit: Option<i64>,
    offset: Option<i64>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ItemParams {
    tenant: Option<String>,
    collection_id: Option<Uuid>,
    limit: Option<i64>,
    offset: Option<i64>,
}

pub(crate) async fn tags(
    State(state): State<ApiState>,
    params: Result<Query<ListParams>, QueryRejection>,
) -> Response {
    let (tenant, page) = match scope(params) {
        Ok(scope) => scope,
        Err(code) => return bad_request(code),
    };
    listed(list_tags(state.database.pool(), &tenant, page).await)
}

pub(crate) async fn collections(
    State(state): State<ApiState>,
    params: Result<Query<ListParams>, QueryRejection>,
) -> Response {
    let (tenant, page) = match scope(params) {
        Ok(scope) => scope,
        Err(code) => return bad_request(code),
    };
    listed(list_collections(state.database.pool(), &tenant, page).await)
}

pub(crate) async fn collection_items(
    State(state): State<ApiState>,
    params: Result<Query<ItemParams>, QueryRejection>,
) -> Response {
    let Ok(Query(params)) = params else {
        return bad_request("invalid_parameters");
    };
    let (Some(tenant), Some(collection_id)) = (params.tenant, params.collection_id) else {
        return bad_request("missing_tenant_or_collection");
    };
    let Ok(page) = page(params.limit, params.offset) else {
        return bad_request("invalid_parameters");
    };
    listed(list_collection_items(state.database.pool(), &tenant, collection_id, page).await)
}

fn scope(
    params: Result<Query<ListParams>, QueryRejection>,
) -> Result<(String, UserContentPage), &'static str> {
    let Query(params) = params.map_err(|_| "invalid_parameters")?;
    let tenant = params.tenant.ok_or("missing_tenant")?;
    let page = page(params.limit, params.offset).map_err(|_| "invalid_parameters")?;
    Ok((tenant, page))
}

fn page(limit: Option<i64>, offset: Option<i64>) -> Result<UserContentPage, UserContentError> {
    UserContentPage::new(limit.unwrap_or(DEFAULT_LIMIT), offset.unwrap_or(0))
}

fn listed<T: serde::Serialize>(list: Result<T, UserContentError>) -> Response {
    user_content_response(list.map(|list| serde_json::json!(list)))
}
