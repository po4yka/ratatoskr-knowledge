//! What goes when an archive service states a conversation or a project again after a deletion.
//!
//! A tombstone names the deleted archive, but the deleted text can also be in a revision that was
//! announced under another archive, because a fact describes the record as it stood and not only
//! what its archive holds. No tombstone removes that revision. The repair fact does, and it does not
//! wait for its own analysis, which can need days under the archive spend limit.
//!
//! A repair names an archive that was imported before the deletion, or carries the instant of the
//! deletion. A later import carries its own later time. Both times come from the same service.

use ratatoskr_identifiers::WireTimestamp;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::deletion::{Spared, execute_deletion_except};
use crate::search::lock_source;
use crate::user_content::{move_to_output, wait_for_next_analysis};
use crate::{DeletionScope, PersistenceError, SourceInboxError};

const OWNER_CONTEXT: &str = "ratatoskr-knowledge";

/// An archive fact that was admitted just now.
pub(crate) struct ArchiveFact<'a> {
    pub(crate) event_id: Uuid,
    pub(crate) tenant_ref: &'a str,
    pub(crate) source_id: &'a str,
    pub(crate) digest_hex: &'a str,
    /// The title of the conversation or project. The digest of a conversation does not cover it.
    pub(crate) title: Option<&'a str>,
    pub(crate) imported_at: WireTimestamp,
}

/// The delivery that was the head of the source before the fact, with its digest.
pub(crate) type PreviousHead = (Uuid, String);

/// Removes what can hold deleted text from the earlier revisions of the source of `fact`, when the
/// tenant deleted an archive between the `previous` head and the fact. `current` says whether the
/// fact became the head.
///
/// - A repair takes every earlier revision. One that a later fact overtook leaves that later head.
/// - Any other new head leaves the previous one, which the producer made right after the deletion.
/// - Without a previous head the deletion took it, and nothing earlier stays.
///
/// The event ids decide what is between: a producer mints them in order, whatever the order of
/// their arrival. An analysis of the same text with the same title stays. What the user keeps moves
/// to an analysis that stays, or waits for the next one.
///
/// # Errors
///
/// Returns [`SourceInboxError`] when a read or a delete fails.
pub(crate) async fn remove_earlier_revisions(
    transaction: &mut Transaction<'_, Postgres>,
    previous: Option<PreviousHead>,
    fact: &ArchiveFact<'_>,
    current: bool,
) -> Result<(), SourceInboxError> {
    let since = previous.as_ref().filter(|_| current).map(|(id, _)| *id);
    let (deleted, repair) = deletion_before(transaction, since, fact).await?;
    if !deleted || !(current || repair) {
        return Ok(());
    }
    let mut spared = Spared {
        event_ids: vec![fact.event_id],
        digests: Vec::new(),
    };
    if let Some((event_id, digest)) = previous.filter(|_| !(current && repair)) {
        spared.event_ids.push(event_id);
        spared.digests.push(digest);
    }
    if says_the_same(transaction, fact).await? {
        spared.digests.push(fact.digest_hex.to_owned());
    }
    if !has_more(transaction, fact, &spared).await? {
        return Ok(());
    }
    keep_user_content(transaction, fact, &spared.digests).await?;
    let scope = DeletionScope::Source {
        tenant_ref: fact.tenant_ref.to_owned(),
        owner_context: OWNER_CONTEXT.to_owned(),
        source_document_id: fact.source_id.to_owned(),
    };
    execute_deletion_except(transaction, &scope, &spared).await?;
    Ok(())
}

/// The event id, the source, the digest and the title of a delivered fact, and the head of its source.
type DeliveredRepair = (Uuid, String, String, Option<String>, Uuid, String);

/// Applies the repairs of an archive tombstone that were delivered before it: a tombstone that
/// failed at first is retried, and its repairs are handled in between.
///
/// # Errors
///
/// Returns [`SourceInboxError`] when a read or a delete fails.
pub(crate) async fn apply_delivered_repairs(
    transaction: &mut Transaction<'_, Postgres>,
    tombstone: Uuid,
    tenant_ref: &str,
    observed_at: WireTimestamp,
) -> Result<(), SourceInboxError> {
    let repairs: Vec<DeliveredRepair> = sqlx::query_as(
        "select distinct on (i.source_id) i.event_id, i.source_id, i.content_digest_hex,
                coalesce(i.snapshot #>> '{conversation,title}', i.snapshot #>> '{project,title}'),
                h.inbox_event_id, h.content_digest_hex
         from knowledge.source_analysis_inbox i
         join knowledge.source_analysis_heads h
           on h.family = i.family and h.tenant_ref = i.tenant_ref and h.source_id = i.source_id
         where i.family = 'ai_archive' and i.tenant_ref = $1 and i.event_id > $2
           and i.subject <> 'ai_archive.subject.tombstoned.v1'
           and i.observed_at <= $3::timestamptz
         order by i.source_id, i.event_id desc",
    )
    .bind(tenant_ref)
    .bind(tombstone)
    .bind(observed_at.to_string())
    .fetch_all(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    for (event_id, source_id, digest_hex, title, head, head_digest) in repairs {
        let fact = ArchiveFact {
            event_id,
            tenant_ref,
            source_id: &source_id,
            digest_hex: &digest_hex,
            title: title.as_deref(),
            // The query took only facts that were imported up to this instant.
            imported_at: observed_at,
        };
        // As for a repair that a later fact overtook: the head stays with its analysis.
        remove_earlier_revisions(transaction, Some((head, head_digest)), &fact, false).await?;
    }
    Ok(())
}

/// Whether the tenant deleted an archive after the event `since` and before the fact, and whether
/// the fact repairs what such a deletion left.
async fn deletion_before(
    transaction: &mut Transaction<'_, Postgres>,
    since: Option<Uuid>,
    fact: &ArchiveFact<'_>,
) -> Result<(bool, bool), SourceInboxError> {
    Ok(sqlx::query_as(
        "select count(*) > 0, coalesce(bool_or(observed_at >= $4::timestamptz), false)
         from knowledge.ai_archive_tombstones
         where tenant_ref = $1 and subject_kind = 'archive'
           and event_id > coalesce($2, '00000000-0000-0000-0000-000000000000'::uuid)
           and event_id < $3",
    )
    .bind(fact.tenant_ref)
    .bind(since)
    .bind(fact.event_id)
    .bind(fact.imported_at.to_string())
    .fetch_one(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?)
}

/// Whether the source has a revision or a delivery that is not `spared`.
async fn has_more(
    transaction: &mut Transaction<'_, Postgres>,
    fact: &ArchiveFact<'_>,
    spared: &Spared,
) -> Result<bool, SourceInboxError> {
    Ok(sqlx::query_scalar(
        "select exists (select 1 from knowledge.source_refs
                        where tenant_ref = $1 and owner_context = $2 and source_document_id = $3
                          and content_digest_hex <> all($4))
             or exists (select 1 from knowledge.source_analysis_inbox
                        where family = 'ai_archive' and tenant_ref = $1 and source_id = $3
                          and event_id <> all($5))",
    )
    .bind(fact.tenant_ref)
    .bind(OWNER_CONTEXT)
    .bind(fact.source_id)
    .bind(&spared.digests)
    .bind(&spared.event_ids)
    .fetch_one(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?)
}

/// Whether each stored revision with the digest of `fact` has an accepted analysis with its title.
/// One without an analysis can have a response about another title, so it does not stay.
async fn says_the_same(
    transaction: &mut Transaction<'_, Postgres>,
    fact: &ArchiveFact<'_>,
) -> Result<bool, SourceInboxError> {
    Ok(sqlx::query_scalar(
        "select coalesce(bool_and(output.output_id is not null
                                  and output.document ->> 'title' is not distinct from $5), false)
         from knowledge.source_refs revision
         left join knowledge.analysis_runs run on run.source_ref_id = revision.source_ref_id
         left join knowledge.analysis_outputs output
           on output.run_id = run.run_id and output.accepted
         where revision.tenant_ref = $1 and revision.owner_context = $2
           and revision.source_document_id = $3 and revision.content_digest_hex = $4",
    )
    .bind(fact.tenant_ref)
    .bind(OWNER_CONTEXT)
    .bind(fact.source_id)
    .bind(fact.digest_hex)
    .bind(fact.title)
    .fetch_one(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?)
}

/// Moves the tags, the favorite and the collection places of the analyses that go to the newest one
/// with one of `digests`. When there is none they wait for the next analysis of the source.
async fn keep_user_content(
    transaction: &mut Transaction<'_, Postgres>,
    fact: &ArchiveFact<'_>,
    digests: &[String],
) -> Result<(), SourceInboxError> {
    lock_source(transaction, fact.tenant_ref, fact.source_id)
        .await
        .map_err(PersistenceError::Query)?;
    let outputs: Vec<(Uuid, bool)> = sqlx::query_as(
        "select output.output_id, revision.content_digest_hex = any($4) and output.accepted
         from knowledge.source_refs revision
         join knowledge.analysis_runs run on run.source_ref_id = revision.source_ref_id
         join knowledge.analysis_outputs output on output.run_id = run.run_id
         where revision.tenant_ref = $1 and revision.owner_context = $2
           and revision.source_document_id = $3
         order by output.created_at desc, output.output_id desc",
    )
    .bind(fact.tenant_ref)
    .bind(OWNER_CONTEXT)
    .bind(fact.source_id)
    .bind(digests)
    .fetch_all(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    let kept = outputs.iter().find(|(_, stays)| *stays).map(|(id, _)| *id);
    let others: Vec<Uuid> = outputs
        .into_iter()
        .map(|(id, _)| id)
        .filter(|id| Some(*id) != kept)
        .collect();
    match kept {
        Some(kept) => move_to_output(transaction, kept, &others).await,
        None => wait_for_next_analysis(transaction, fact.tenant_ref, fact.source_id, &others).await,
    }
    .map_err(PersistenceError::Query)?;
    Ok(())
}
