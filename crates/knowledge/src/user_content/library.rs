//! Tags and collections as lists: read in pages, renamed and removed.

use ratatoskr_identifiers::WireTimestamp;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    CollectionTarget, ReadState, TagName, UserContentError, close_gaps, conflict_or_database,
    lock_collection, named, parse_read_state, touch,
};
use crate::stored_time::wire_time;

/// The bounds of one page of a list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserContentPage {
    limit: i64,
    offset: i64,
}

impl UserContentPage {
    /// Validates the bounds of a page.
    ///
    /// # Errors
    /// Returns [`UserContentError::Invalid`] when `limit` is outside `1..=100` or `offset` is
    /// negative.
    pub fn new(limit: i64, offset: i64) -> Result<Self, UserContentError> {
        if !(1..=100).contains(&limit) || offset < 0 {
            return Err(UserContentError::Invalid);
        }
        Ok(Self { limit, offset })
    }

    /// Cuts the one row more than the page that says whether another page follows.
    fn list<T>(self, mut items: Vec<T>) -> UserContentList<T> {
        let limit = usize::try_from(self.limit).unwrap_or(usize::MAX);
        let has_more = items.len() > limit;
        items.truncate(limit);
        UserContentList { items, has_more }
    }
}

/// One page of a list.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct UserContentList<T> {
    /// The rows of the page.
    pub items: Vec<T>,
    /// Whether another row follows this page.
    pub has_more: bool,
}

/// One tag of an analysis.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AnalysisTag {
    /// The identity of the tag.
    pub tag_id: Uuid,
    /// The name as the user wrote it.
    pub name: String,
}

/// One tag in the list of a tenant.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct TagSummary {
    /// The identity of the tag.
    pub tag_id: Uuid,
    /// The name as the user wrote it.
    pub name: String,
    /// The analyses that a search with this tag can return.
    pub item_count: i64,
}

/// One collection in the list of a tenant.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct CollectionSummary {
    /// The identity of the collection.
    pub collection_id: Uuid,
    /// The name as the user wrote it.
    pub name: String,
    /// The number of its items.
    pub item_count: i64,
    /// The last change of the name or of the items.
    pub updated_at: WireTimestamp,
}

/// One page of the items of a collection.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct CollectionPage {
    /// The name of the collection as the user wrote it.
    pub name: String,
    /// The number of all its items, as the list of collections shows it.
    pub item_count: i64,
    /// The items of the page.
    pub items: Vec<CollectionEntry>,
    /// Whether another item follows this page.
    pub has_more: bool,
}

/// One item of a collection with what a list shows of it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct CollectionEntry {
    /// Zero-based position.
    pub position: u32,
    /// What the item names. The commands on an item take the same value.
    pub target: CollectionTarget,
    /// The analysis, or nothing when the item names a source revision.
    pub analysis_id: Option<Uuid>,
    /// The document of the item.
    pub document_id: String,
    /// The title, when the document has one.
    pub title: Option<String>,
    /// The read state of the analysis.
    pub read_state: Option<ReadState>,
}

/// Lists the tags of a tenant by name.
///
/// # Errors
/// Returns a persistence error.
pub async fn list_tags(
    pool: &PgPool,
    tenant: &str,
    page: UserContentPage,
) -> Result<UserContentList<TagSummary>, UserContentError> {
    let rows: Vec<(Uuid, String, i64)> = sqlx::query_as(
        "select t.tag_id, t.display_name as name,
                (select count(*) from knowledge.analysis_taggings g
                 join knowledge.search_documents s
                   on s.latest_output_id = g.output_id and s.tenant_ref = g.tenant_ref
                 where g.tag_id = t.tag_id and g.tenant_ref = t.tenant_ref) as item_count
         from knowledge.tags t where t.tenant_ref = $1
         order by t.normalized_name, t.tag_id limit $2 offset $3",
    )
    .bind(tenant)
    .bind(page.limit + 1)
    .bind(page.offset)
    .fetch_all(pool)
    .await
    .map_err(UserContentError::Database)?;
    let tags = rows
        .into_iter()
        .map(|(tag_id, name, item_count)| TagSummary {
            tag_id,
            name,
            item_count,
        });
    Ok(page.list(tags.collect()))
}

/// Renames a tag. It never merges two tags.
///
/// # Errors
/// Returns a scoped absence for a foreign tag, and a conflict for the name of another tag.
pub async fn rename_tag(
    pool: &PgPool,
    tenant: &str,
    tag: Uuid,
    name: TagName,
) -> Result<(), UserContentError> {
    let result = sqlx::query(
        "update knowledge.tags set normalized_name = $3, display_name = $4
         where tag_id = $1 and tenant_ref = $2",
    )
    .bind(tag)
    .bind(tenant)
    .bind(name.normalized)
    .bind(name.display)
    .execute(pool)
    .await
    .map_err(conflict_or_database)?;
    found(&result)
}

/// Deletes a tag and its taggings. The analyses stay.
///
/// # Errors
/// Returns a scoped absence for a foreign tag.
pub async fn delete_tag(pool: &PgPool, tenant: &str, tag: Uuid) -> Result<(), UserContentError> {
    let result = sqlx::query("delete from knowledge.tags where tag_id = $1 and tenant_ref = $2")
        .bind(tag)
        .bind(tenant)
        .execute(pool)
        .await
        .map_err(UserContentError::Database)?;
    found(&result)
}

/// Removes a tag from an analysis.
///
/// # Errors
/// Returns a scoped absence when the analysis does not have the tag.
pub async fn untag_analysis(
    pool: &PgPool,
    tenant: &str,
    tag: Uuid,
    output: Uuid,
) -> Result<(), UserContentError> {
    let result = sqlx::query(
        "delete from knowledge.analysis_taggings
         where tag_id = $1 and output_id = $2 and tenant_ref = $3",
    )
    .bind(tag)
    .bind(output)
    .bind(tenant)
    .execute(pool)
    .await
    .map_err(UserContentError::Database)?;
    found(&result)
}

/// Lists the collections of a tenant, the one that was changed last first.
///
/// # Errors
/// Returns a persistence error.
pub async fn list_collections(
    pool: &PgPool,
    tenant: &str,
    page: UserContentPage,
) -> Result<UserContentList<CollectionSummary>, UserContentError> {
    let rows: Vec<(Uuid, String, i64, i64)> = sqlx::query_as(
        "select c.collection_id, c.name,
                (select count(*) from knowledge.collection_items i
                 where i.collection_id = c.collection_id
                   and i.waiting_source_id is null) as item_count,
                (extract(epoch from c.updated_at) * 1000000)::bigint as updated_at
         from knowledge.collections c where c.tenant_ref = $1
         order by c.updated_at desc, c.collection_id desc limit $2 offset $3",
    )
    .bind(tenant)
    .bind(page.limit + 1)
    .bind(page.offset)
    .fetch_all(pool)
    .await
    .map_err(UserContentError::Database)?;
    let collections = rows
        .into_iter()
        .map(|(collection_id, name, item_count, updated_at)| {
            Ok(CollectionSummary {
                collection_id,
                name,
                item_count,
                updated_at: wire_time(updated_at).ok_or(UserContentError::DatabaseValue)?,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(page.list(collections))
}

/// Renames a collection.
///
/// # Errors
/// Returns invalid for an empty or oversized name, a scoped absence for a foreign collection, and
/// a conflict for the name of another collection.
pub async fn rename_collection(
    pool: &PgPool,
    tenant: &str,
    collection: Uuid,
    name: &str,
) -> Result<(), UserContentError> {
    let (name, normalized) = named(name, 256)?;
    let result = sqlx::query(
        "update knowledge.collections set name = $3, normalized_name = $4, updated_at = now()
         where collection_id = $1 and tenant_ref = $2",
    )
    .bind(collection)
    .bind(tenant)
    .bind(name)
    .bind(normalized)
    .execute(pool)
    .await
    .map_err(conflict_or_database)?;
    found(&result)
}

/// Deletes a collection and its items. The analyses stay.
///
/// # Errors
/// Returns a scoped absence for a foreign collection.
pub async fn delete_collection(
    pool: &PgPool,
    tenant: &str,
    collection: Uuid,
) -> Result<(), UserContentError> {
    let result = sqlx::query(
        "delete from knowledge.collections where collection_id = $1 and tenant_ref = $2",
    )
    .bind(collection)
    .bind(tenant)
    .execute(pool)
    .await
    .map_err(UserContentError::Database)?;
    found(&result)
}

/// Removes an item and closes its gap. The analysis stays.
///
/// # Errors
/// Returns a scoped absence for a foreign collection and for a target that is not in it.
pub async fn remove_collection_item(
    pool: &PgPool,
    tenant: &str,
    collection: Uuid,
    target: CollectionTarget,
) -> Result<(), UserContentError> {
    let mut tx = pool.begin().await.map_err(UserContentError::Database)?;
    lock_collection(&mut tx, tenant, collection).await?;
    let (output, source) = match target {
        CollectionTarget::Analysis(id) => (Some(id), None),
        CollectionTarget::Source(id) => (None, Some(id)),
    };
    let result = sqlx::query(
        "delete from knowledge.collection_items
         where collection_id = $1 and (output_id = $2 or source_ref_id = $3)",
    )
    .bind(collection)
    .bind(output)
    .bind(source)
    .execute(&mut *tx)
    .await
    .map_err(UserContentError::Database)?;
    found(&result)?;
    close_gaps(&mut tx, collection).await?;
    touch(&mut tx, collection).await?;
    tx.commit().await.map_err(UserContentError::Database)
}

type EntryRow = (
    i64,
    Option<Uuid>,
    Option<Uuid>,
    String,
    Option<String>,
    Option<String>,
);

/// Lists the items of a collection in their order.
///
/// # Errors
/// Returns a scoped absence for a foreign collection.
pub async fn list_collection_items(
    pool: &PgPool,
    tenant: &str,
    collection: Uuid,
    page: UserContentPage,
) -> Result<CollectionPage, UserContentError> {
    let collection_row: Option<(String, i64)> = sqlx::query_as(
        "select c.name, (select count(*) from knowledge.collection_items i
                         where i.collection_id = c.collection_id
                           and i.waiting_source_id is null)
         from knowledge.collections c where c.collection_id = $1 and c.tenant_ref = $2",
    )
    .bind(collection)
    .bind(tenant)
    .fetch_optional(pool)
    .await
    .map_err(UserContentError::Database)?;
    let (name, item_count) = collection_row.ok_or(UserContentError::NotFound)?;
    // A deleted analysis leaves a gap until the next change, and a place that waits for an analysis
    // is not shown, so the position is counted.
    let rows: Vec<EntryRow> = sqlx::query_as(
        "select row_number() over (order by i.position) - 1, i.output_id, i.source_ref_id,
                r.source_document_id,
                coalesce(nullif(d.title, ''), o.document ->> 'title'),
                case when i.output_id is not null then coalesce(u.read_state, 'unread') end
         from knowledge.collection_items i
         left join knowledge.analysis_outputs o on o.output_id = i.output_id
         left join knowledge.analysis_runs a on a.run_id = o.run_id
         join knowledge.source_refs r
           on r.source_ref_id = coalesce(i.source_ref_id, a.source_ref_id)
          and r.tenant_ref = i.tenant_ref
         left join knowledge.search_documents d
           on d.source_ref_id = r.source_ref_id
          and (i.output_id is null or d.latest_output_id = i.output_id)
         left join knowledge.analysis_user_states u
           on u.output_id = i.output_id and u.tenant_ref = i.tenant_ref
         where i.collection_id = $1 and i.tenant_ref = $2 and i.waiting_source_id is null
         order by i.position limit $3 offset $4",
    )
    .bind(collection)
    .bind(tenant)
    .bind(page.limit + 1)
    .bind(page.offset)
    .fetch_all(pool)
    .await
    .map_err(UserContentError::Database)?;
    let entries = rows.into_iter().map(entry).collect::<Result<Vec<_>, _>>()?;
    let list = page.list(entries);
    Ok(CollectionPage {
        name,
        item_count,
        items: list.items,
        has_more: list.has_more,
    })
}

fn entry(
    (position, output, source, document_id, title, read_state): EntryRow,
) -> Result<CollectionEntry, UserContentError> {
    let target = match (output, source) {
        (Some(id), None) => CollectionTarget::Analysis(id),
        (None, Some(id)) => CollectionTarget::Source(id),
        _ => return Err(UserContentError::DatabaseValue),
    };
    Ok(CollectionEntry {
        position: u32::try_from(position).map_err(|_| UserContentError::DatabaseValue)?,
        target,
        analysis_id: output,
        document_id,
        title,
        read_state: read_state.as_deref().map(parse_read_state).transpose()?,
    })
}

fn found(result: &sqlx::postgres::PgQueryResult) -> Result<(), UserContentError> {
    if result.rows_affected() == 0 {
        Err(UserContentError::NotFound)
    } else {
        Ok(())
    }
}
