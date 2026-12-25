//! A source is searchable as its current revision, not as every revision it ever had, and what the
//! user keeps on the source follows that revision.

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::{SearchDocumentProjection, record_search_document, record_search_projection_input};
use crate::user_content::follow_source;

/// Makes an accepted output the search entry of its source, when its revision is the current one,
/// and moves the tags, the favorite and the collection places of the older outputs to the output
/// that search shows.
///
/// This is the one place where the shown output of a source changes. The analyses and raw
/// responses of the other revisions stay as history. Their projection input goes with their entry,
/// so that a rebuild of the search documents cannot bring the old text back: a survivor
/// re-announcement after a privacy deletion replaces the head with the text that is left, and the
/// text the deleted export wrote must stop being served (XR-021 CONTRACTS.md R5-08 rule 2).
///
/// # Errors
///
/// Returns the underlying [`sqlx::Error`] when a write fails.
pub(crate) async fn show_output(
    transaction: &mut Transaction<'_, Postgres>,
    projection: &SearchDocumentProjection,
) -> Result<(), sqlx::Error> {
    // Two revisions of one source that finish together must see each other.
    let source_id = projection.document_id.to_string();
    lock_source(transaction, &projection.tenant_ref, &source_id).await?;
    record_search_projection_input(&mut **transaction, projection).await?;
    record_search_document(&mut **transaction, projection).await?;
    let current = current_revision(transaction, projection.source_ref_id).await?;
    let superseded: Vec<Uuid> = match current {
        Current::Only => Vec::new(),
        Current::Revision(current) => {
            sqlx::query_scalar(
                "select revision.source_ref_id
                 from knowledge.source_refs shown
                 join knowledge.source_refs revision
                   on revision.tenant_ref = shown.tenant_ref
                  and revision.source_document_id = shown.source_document_id
                 where shown.source_ref_id = $1
                   and revision.source_ref_id is distinct from $2",
            )
            .bind(projection.source_ref_id)
            .bind(current)
            .fetch_all(&mut **transaction)
            .await?
        }
    };
    for statement in [
        "delete from knowledge.search_projection_inputs where source_ref_id = any($1)",
        "delete from knowledge.search_documents where source_ref_id = any($1)",
    ] {
        sqlx::query(statement)
            .bind(&superseded)
            .execute(&mut **transaction)
            .await?;
    }
    let current = match current {
        Current::Only => Some(projection.source_ref_id),
        Current::Revision(current) => current,
    };
    follow_source(transaction, current, superseded).await
}

/// Waits for the other transactions that change what search shows for a source, or what waits for
/// its next analysis, and keeps them out until this one ends.
///
/// # Errors
///
/// Returns the underlying [`sqlx::Error`] when the database cannot be reached.
pub(crate) async fn lock_source(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_ref: &str,
    source_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("source:{tenant_ref}:{source_id}"))
        .execute(&mut **transaction)
        .await?;
    Ok(())
}

/// Which revision of a source search may show.
#[derive(Debug, Clone, Copy)]
enum Current {
    /// The source has one revision, as an extracted document has: another text is another document.
    Only,
    /// This revision, or none while the current one has no analysis yet.
    Revision(Option<Uuid>),
}

/// Finds the current revision of the source that `source_ref_id` is a revision of.
async fn current_revision(
    transaction: &mut Transaction<'_, Postgres>,
    source_ref_id: Uuid,
) -> Result<Current, sqlx::Error> {
    let note: bool = sqlx::query_scalar(
        "select owner_context = 'ratatoskr-notes' from knowledge.source_refs
         where source_ref_id = $1",
    )
    .bind(source_ref_id)
    .fetch_one(&mut **transaction)
    .await?;
    // A note has no head row: the notes intake analyses only the current change of a file, in
    // connection-sequence order, so the revision that is shown now is the current one.
    if note {
        return Ok(Current::Revision(Some(source_ref_id)));
    }
    // A conversation, a project or a social post is its head delivery, analysed or not.
    let head: Option<Option<Uuid>> = sqlx::query_scalar(
        "select revision.source_ref_id
         from knowledge.source_refs shown
         join knowledge.source_analysis_heads head
           on head.tenant_ref = shown.tenant_ref and head.source_id = shown.source_document_id
         join knowledge.source_analysis_inbox delivery on delivery.event_id = head.inbox_event_id
         left join knowledge.source_refs revision
           on revision.tenant_ref = shown.tenant_ref
          and revision.owner_context = shown.owner_context
          and revision.source_document_id = shown.source_document_id
          and revision.content_digest_hex = head.content_digest_hex
          and revision.ai_archive_id = coalesce(delivery.archive_id, '')
         where shown.source_ref_id = $1",
    )
    .bind(source_ref_id)
    .fetch_optional(&mut **transaction)
    .await?;
    if let Some(head) = head {
        return Ok(Current::Revision(head));
    }
    // A repository is the revision of its newest request that has an analysis. The Catalog creates
    // the request id with the revision and can send it later, so the time in the id orders better
    // than the arrival. An id without a time falls back to the first admission.
    let repository: Option<Uuid> = sqlx::query_scalar(
        "select revision.source_ref_id
         from knowledge.source_refs shown
         join knowledge.repository_analysis_requests request
           on request.tenant_ref = shown.tenant_ref
          and request.repository_id::text = shown.source_document_id
         join knowledge.source_refs revision
           on revision.tenant_ref = shown.tenant_ref
          and revision.source_document_id = shown.source_document_id
          and revision.content_digest_hex = request.content_digest_hex
         where shown.source_ref_id = $1
           and exists (select 1 from knowledge.analysis_runs run
                       join knowledge.analysis_outputs output on output.run_id = run.run_id
                       where run.source_ref_id = revision.source_ref_id and output.accepted)
         order by request.requested_at desc, request.request_id desc
         limit 1",
    )
    .bind(source_ref_id)
    .fetch_optional(&mut **transaction)
    .await?;
    Ok(repository.map_or(Current::Only, |revision| Current::Revision(Some(revision))))
}
