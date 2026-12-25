//! What the user keeps on an archived conversation or project whose analyses a deletion removed.
//!
//! The fact that repairs the conversation comes after the tombstone, and its analysis can need
//! days. Until then the tags, the favorite and the collection places wait under the id of the
//! source, without any text of it. The caller holds the lock of the source, so an analysis that
//! finishes at the same time finds what waits or is found.

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::search::lock_source;

/// Takes the tags, the favorite and the collection places from `outputs`, which are all of the
/// source, and lets them wait for its next analysis. With what waits already they become one.
///
/// # Errors
///
/// Returns the underlying [`sqlx::Error`] when a write fails.
pub(crate) async fn wait_for_next_analysis(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_ref: &str,
    source_id: &str,
    outputs: &[Uuid],
) -> Result<(), sqlx::Error> {
    // The commands of the user lock a tag or a collection before its rows, so this does too.
    for statement in [
        "select from knowledge.tags where tag_id in
             (select tag_id from knowledge.analysis_taggings where output_id = any($1))
         order by tag_id for key share",
        "select from knowledge.collections where collection_id in
             (select collection_id from knowledge.collection_items where output_id = any($1))
         order by collection_id for update",
    ] {
        sqlx::query(statement)
            .bind(outputs)
            .execute(&mut **transaction)
            .await?;
    }
    let waits = sqlx::query(
        "insert into knowledge.waiting_sources (tenant_ref, source_id, favorite)
         select $1, $2, favorite
         from (select exists (select 1 from knowledge.analysis_user_states
                              where output_id = any($3) and favorite) as favorite) state
         where favorite
            or exists (select 1 from knowledge.analysis_taggings where output_id = any($3))
            or exists (select 1 from knowledge.collection_items where output_id = any($3))
         on conflict (tenant_ref, source_id) do update set
             favorite = knowledge.waiting_sources.favorite or excluded.favorite,
             waiting_since = now()",
    )
    .bind(tenant_ref)
    .bind(source_id)
    .bind(outputs)
    .execute(&mut **transaction)
    .await?;
    if waits.rows_affected() == 0 {
        return Ok(());
    }
    for statement in [
        "insert into knowledge.waiting_taggings (tag_id, tenant_ref, source_id, created_at)
         select tag_id, $1, $2, min(created_at) from knowledge.analysis_taggings
         where output_id = any($3) group by tag_id
         on conflict do nothing",
        // Of several places in one collection the one that waits already stays, or else the first.
        "delete from knowledge.collection_items item
         where output_id = any($3) and exists (
             select 1 from knowledge.collection_items kept
             where kept.collection_id = item.collection_id
               and (kept.tenant_ref = $1 and kept.waiting_source_id = $2
                    or kept.output_id = any($3) and kept.position < item.position))",
        "update knowledge.collection_items set output_id = null, waiting_source_id = $2
         where tenant_ref = $1 and output_id = any($3)",
    ] {
        sqlx::query(statement)
            .bind(tenant_ref)
            .bind(source_id)
            .bind(outputs)
            .execute(&mut **transaction)
            .await?;
    }
    Ok(())
}

/// [`wait_for_next_analysis`] for each source with an analysis that the deletion of an archive is
/// about to remove. The caller does not know yet which of them a repair brings back.
///
/// # Errors
///
/// Returns the underlying [`sqlx::Error`] when a read or a write fails.
pub(crate) async fn wait_after_archive(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_ref: &str,
    ai_archive_id: &str,
) -> Result<(), sqlx::Error> {
    // The time counts from the last deletion that took the current fact of the source.
    sqlx::query(
        "update knowledge.waiting_sources waits set waiting_since = now()
         from knowledge.source_analysis_heads head
         join knowledge.source_analysis_inbox delivery on delivery.event_id = head.inbox_event_id
         where waits.tenant_ref = $1 and head.tenant_ref = $1
           and head.source_id = waits.source_id and delivery.archive_id = $2",
    )
    .bind(tenant_ref)
    .bind(ai_archive_id)
    .execute(&mut **transaction)
    .await?;
    // Every source is locked before the first label, in one order, so that the analysis of one of
    // them cannot wait for a collection that this holds while this waits for that source.
    let sources: Vec<String> = sqlx::query_scalar(
        "select distinct revision.source_document_id
         from knowledge.source_refs deleted
         join knowledge.source_refs revision
           on revision.tenant_ref = deleted.tenant_ref
          and revision.source_document_id = deleted.source_document_id
         join knowledge.analysis_runs run on run.source_ref_id = revision.source_ref_id
         join knowledge.analysis_outputs output on output.run_id = run.run_id
         where deleted.tenant_ref = $1 and deleted.ai_archive_id = $2
           and (exists (select 1 from knowledge.analysis_taggings
                        where output_id = output.output_id)
                or exists (select 1 from knowledge.collection_items
                           where output_id = output.output_id)
                or exists (select 1 from knowledge.analysis_user_states
                           where output_id = output.output_id and favorite))
         order by revision.source_document_id",
    )
    .bind(tenant_ref)
    .bind(ai_archive_id)
    .fetch_all(&mut **transaction)
    .await?;
    for source_id in &sources {
        lock_source(transaction, tenant_ref, source_id).await?;
    }
    for source_id in &sources {
        let outputs: Vec<Uuid> = sqlx::query_scalar(
            "select output.output_id
             from knowledge.source_refs revision
             join knowledge.analysis_runs run on run.source_ref_id = revision.source_ref_id
             join knowledge.analysis_outputs output on output.run_id = run.run_id
             where revision.tenant_ref = $1 and revision.ai_archive_id = $2
               and revision.source_document_id = $3",
        )
        .bind(tenant_ref)
        .bind(ai_archive_id)
        .bind(source_id)
        .fetch_all(&mut **transaction)
        .await?;
        wait_for_next_analysis(transaction, tenant_ref, source_id, &outputs).await?;
    }
    Ok(())
}

/// Gives what waits to the analyses of the tenant that search shows already.
///
/// # Errors
///
/// Returns the underlying [`sqlx::Error`] when a read or a write fails.
pub(crate) async fn give_to_shown(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_ref: &str,
) -> Result<(), sqlx::Error> {
    let shown: Vec<Uuid> = sqlx::query_scalar(
        "select entry.latest_output_id
         from knowledge.waiting_sources waits
         join knowledge.search_documents entry
           on entry.tenant_ref = waits.tenant_ref and entry.document_id::text = waits.source_id
         where waits.tenant_ref = $1
         order by waits.source_id",
    )
    .bind(tenant_ref)
    .fetch_all(&mut **transaction)
    .await?;
    for output in shown {
        give_waiting(transaction, output).await?;
    }
    Ok(())
}

/// Gives what waits for the source of the output `shown` to that output.
///
/// # Errors
///
/// Returns the underlying [`sqlx::Error`] when a read or a write fails.
pub(crate) async fn give_waiting(
    transaction: &mut Transaction<'_, Postgres>,
    shown: Uuid,
) -> Result<(), sqlx::Error> {
    // No lock of this row: a merge of tags holds its tags and needs the row.
    let waits: Option<(String, String)> = sqlx::query_as(
        "select waits.tenant_ref, waits.source_id
         from knowledge.analysis_outputs output
         join knowledge.analysis_runs run on run.run_id = output.run_id
         join knowledge.source_refs revision on revision.source_ref_id = run.source_ref_id
         join knowledge.waiting_sources waits
           on waits.tenant_ref = revision.tenant_ref
          and waits.source_id = revision.source_document_id
         where output.output_id = $1",
    )
    .bind(shown)
    .fetch_optional(&mut **transaction)
    .await?;
    let Some((tenant_ref, source_id)) = waits else {
        return Ok(());
    };
    for statement in [
        "select from knowledge.tags where tag_id in
             (select tag_id from knowledge.waiting_taggings
              where tenant_ref = $1 and source_id = $2)
         order by tag_id for key share",
        "select from knowledge.collections where collection_id in
             (select collection_id from knowledge.collection_items
              where tenant_ref = $1 and waiting_source_id = $2)
         order by collection_id for update",
    ] {
        sqlx::query(statement)
            .bind(&tenant_ref)
            .bind(&source_id)
            .execute(&mut **transaction)
            .await?;
    }
    for statement in [
        "insert into knowledge.analysis_taggings (tag_id, output_id, tenant_ref, created_at)
         select tag_id, $3, tenant_ref, created_at from knowledge.waiting_taggings
         where tenant_ref = $1 and source_id = $2
         on conflict do nothing",
        "insert into knowledge.analysis_user_states (tenant_ref, output_id, favorite)
         select tenant_ref, $3, true from knowledge.waiting_sources
         where tenant_ref = $1 and source_id = $2 and favorite
         on conflict (tenant_ref, output_id) do update set favorite = true, updated_at = now()",
        // In a collection where the output has a place, that place stays and the other one goes
        // with the row of the source.
        "update knowledge.collection_items item set output_id = $3, waiting_source_id = null
         where tenant_ref = $1 and waiting_source_id = $2 and not exists (
             select 1 from knowledge.collection_items own
             where own.collection_id = item.collection_id and own.output_id = $3)",
        "delete from knowledge.waiting_sources
         where tenant_ref = $1 and source_id = $2 and $3::uuid is not null",
    ] {
        sqlx::query(statement)
            .bind(&tenant_ref)
            .bind(&source_id)
            .bind(shown)
            .execute(&mut **transaction)
            .await?;
    }
    Ok(())
}
