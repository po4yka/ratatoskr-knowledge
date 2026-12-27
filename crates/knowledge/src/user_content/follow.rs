//! The user keeps a tag, a favorite and a collection place on a source, not on one analysis.

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::waiting::give_waiting;

/// Moves the tags, the favorite and the collection places of every other accepted output of a
/// source to the output that search shows for its `current` revision.
///
/// What waited for an analysis of the source goes to that output too. Without a shown output nothing
/// moves. What the shown output has already, it keeps once, with its own place.
///
/// The read state and the highlights belong to the text, so they move only between the outputs of one
/// revision. The feedback stays, because it judges one analysis.
///
/// # Errors
///
/// Returns the underlying [`sqlx::Error`] when a write fails.
pub(crate) async fn follow_source(
    transaction: &mut Transaction<'_, Postgres>,
    current: Option<Uuid>,
    mut revisions: Vec<Uuid>,
) -> Result<(), sqlx::Error> {
    let Some(current) = current else {
        return Ok(());
    };
    let shown: Option<Uuid> = sqlx::query_scalar(
        "select latest_output_id from knowledge.search_documents where source_ref_id = $1",
    )
    .bind(current)
    .fetch_optional(&mut **transaction)
    .await?;
    let Some(shown) = shown else {
        return Ok(());
    };
    revisions.push(current);
    let others: Vec<Uuid> = sqlx::query_scalar(
        "select output.output_id
         from knowledge.analysis_runs run
         join knowledge.analysis_outputs output on output.run_id = run.run_id
         where run.source_ref_id = any($1) and output.output_id <> $2",
    )
    .bind(revisions)
    .bind(shown)
    .fetch_all(&mut **transaction)
    .await?;
    move_to_output(transaction, shown, &others).await?;
    move_reading(transaction, shown, current).await?;
    give_waiting(transaction, shown).await
}

/// Moves the tags, the favorite and the collection places of `others` to the output `shown`.
///
/// # Errors
///
/// Returns the underlying [`sqlx::Error`] when a write fails.
pub(crate) async fn move_to_output(
    transaction: &mut Transaction<'_, Postgres>,
    shown: Uuid,
    others: &[Uuid],
) -> Result<(), sqlx::Error> {
    if others.is_empty() {
        return Ok(());
    }
    for statement in [
        // The commands of the user lock a tag or a collection before its rows, so this does too.
        "select from knowledge.tags where tag_id in
             (select tag_id from knowledge.analysis_taggings where output_id = any($2))
             and $1::uuid is not null
         order by tag_id for key share",
        "insert into knowledge.analysis_taggings (tag_id, output_id, tenant_ref, created_at)
         select tag_id, $1, tenant_ref, min(created_at) from knowledge.analysis_taggings
         where output_id = any($2) group by tag_id, tenant_ref
         on conflict do nothing",
        "delete from knowledge.analysis_taggings where output_id = any($2) and output_id <> $1",
        "insert into knowledge.analysis_user_states (tenant_ref, output_id, favorite)
         select distinct tenant_ref, $1, true from knowledge.analysis_user_states
         where output_id = any($2) and favorite
         on conflict (tenant_ref, output_id) do update set favorite = true, updated_at = now()",
        "update knowledge.analysis_user_states set favorite = false, updated_at = now()
         where output_id = any($2) and output_id <> $1 and favorite",
        "select from knowledge.collections where collection_id in
             (select collection_id from knowledge.collection_items where output_id = any($2))
             and $1::uuid is not null
         order by collection_id for update",
        // Of several places in one collection the shown output's own stays, or else the first. The
        // gap that a removed place leaves is closed by the next change, as after a deletion.
        "delete from knowledge.collection_items item
         where output_id = any($2) and exists (
             select 1 from knowledge.collection_items kept
             where kept.collection_id = item.collection_id
               and (kept.output_id = $1
                    or kept.output_id = any($2) and kept.position < item.position))",
        "update knowledge.collection_items set output_id = $1 where output_id = any($2)",
    ] {
        sqlx::query(statement)
            .bind(shown)
            .bind(others)
            .execute(&mut **transaction)
            .await?;
    }
    Ok(())
}

/// Moves the read state and the highlights of the other outputs of the revision `source_ref_id` to the
/// output `shown` of the same revision.
async fn move_reading(
    transaction: &mut Transaction<'_, Postgres>,
    shown: Uuid,
    source_ref_id: Uuid,
) -> Result<(), sqlx::Error> {
    let others: Vec<Uuid> = sqlx::query_scalar(
        "select o.output_id from knowledge.analysis_outputs o
         join knowledge.analysis_runs r on r.run_id = o.run_id
         where r.source_ref_id = $1 and o.output_id <> $2",
    )
    .bind(source_ref_id)
    .bind(shown)
    .fetch_all(&mut **transaction)
    .await?;
    if others.is_empty() {
        return Ok(());
    }
    for statement in [
        "insert into knowledge.analysis_user_states (tenant_ref, output_id, read_state)
         select distinct tenant_ref, $1, 'read' from knowledge.analysis_user_states
         where output_id = any($2) and read_state = 'read'
         on conflict (tenant_ref, output_id) do update set read_state = 'read', updated_at = now()",
        "update knowledge.analysis_user_states set read_state = 'unread', updated_at = now()
         where output_id = any($2) and output_id <> $1 and read_state = 'read'",
        // Of several equal highlights the shown output's own stays, or else the first.
        "delete from knowledge.highlights h
         where output_id = any($2) and exists (
             select 1 from knowledge.highlights kept
             where (kept.tenant_ref, kept.block_id, kept.start_offset, kept.end_offset, kept.style)
                 = (h.tenant_ref, h.block_id, h.start_offset, h.end_offset, h.style)
               and (kept.output_id = $1
                    or kept.output_id = any($2) and kept.highlight_id < h.highlight_id))",
        "update knowledge.highlights set output_id = $1 where output_id = any($2)",
    ] {
        sqlx::query(statement)
            .bind(shown)
            .bind(&others)
            .execute(&mut **transaction)
            .await?;
    }
    Ok(())
}
