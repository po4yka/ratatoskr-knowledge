//! The removal of one item from the library at the request of its owner, and the way back.

use ratatoskr_identifiers::WireTimestamp;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::note_analysis::NOTES_OWNER;
use crate::repository_analysis::answer_pending;
use crate::search::lock_source;
use crate::{
    BlobStore, Database, DeletionError, DeletionScope, LibraryFamily, PersistenceError,
    RepositoryAnalysisError, collect_pending_blobs, execute_deletion,
};

/// One source of the library, by the identity that its owner service gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LibrarySource<'a> {
    /// The tenant whose library has the source.
    pub tenant_ref: &'a str,
    /// The family of the source.
    pub family: LibraryFamily,
    /// The document, repository, post, conversation, project or file.
    pub source_id: Uuid,
}

/// What a removal did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemovalOutcome {
    /// Nothing that Knowledge had of the source before the request is left.
    Removed,
    /// Everything that Knowledge has of the source came after the request, so it stays.
    Kept,
}

/// A removal that could not be finished. The same request can be repeated.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LibraryRemovalError {
    /// Knowledge-owned state could not be read or written.
    #[error(transparent)]
    Persistence(#[from] PersistenceError),
    /// The rows or the blobs could not be deleted.
    #[error(transparent)]
    Deletion(#[from] DeletionError),
    /// A repository request could not be answered.
    #[error(transparent)]
    Settlement(#[from] RepositoryAnalysisError),
}

impl LibrarySource<'_> {
    /// The service that owns the bytes of the revisions of this source. Knowledge keeps the revisions of
    /// posts, conversations and projects itself.
    const fn owner_context(&self) -> &'static str {
        match self.family {
            LibraryFamily::Article => "ratatoskr-extractor",
            LibraryFamily::Repository => "ratatoskr-github",
            LibraryFamily::Note => NOTES_OWNER,
            LibraryFamily::Social
            | LibraryFamily::AiArchiveConversation
            | LibraryFamily::AiArchiveProject => "ratatoskr-knowledge",
        }
    }
}

/// Deletes everything that Knowledge has of `source`, and keeps later facts about it out.
///
/// `requested_at` is when the user asked. A request that is not later than the one that is applied
/// already deletes nothing more, so a caller can repeat it until it succeeds, also when the user sent
/// the source again in the meantime. The rows and the guard commit together, and the blobs go after
/// that: a success says that both are gone.
///
/// # Errors
///
/// Returns [`LibraryRemovalError`] when a row or a blob is left. The same request finishes the work.
pub async fn remove_from_library(
    database: &Database,
    blobs: &BlobStore,
    source: &LibrarySource<'_>,
    requested_at: WireTimestamp,
) -> Result<RemovalOutcome, LibraryRemovalError> {
    let mut transaction = database
        .pool()
        .begin()
        .await
        .map_err(PersistenceError::Query)?;
    lock_rows(&mut transaction, source).await?;
    let outcome = match decide(&mut transaction, source, requested_at).await? {
        Decision::Applied => RemovalOutcome::Removed,
        Decision::Later => RemovalOutcome::Kept,
        Decision::Delete => {
            if source.family == LibraryFamily::Repository {
                answer_pending(&mut transaction, source.tenant_ref, source.source_id).await?;
            }
            let scope = DeletionScope::Source {
                tenant_ref: source.tenant_ref.to_owned(),
                owner_context: source.owner_context().to_owned(),
                source_document_id: source.source_id.to_string(),
            };
            execute_deletion(&mut transaction, &scope).await?;
            guard(&mut transaction, source, requested_at).await?;
            RemovalOutcome::Removed
        }
    };
    transaction
        .commit()
        .await
        .map_err(PersistenceError::Query)?;
    // Also for a repeated request: the first one can have failed between the commit and this.
    collect_pending_blobs(database, blobs).await?;
    Ok(outcome)
}

/// Lets the source in again. It says whether the user ever removed it.
///
/// Nothing appears by that alone: the next fact of the owner service brings the source.
///
/// # Errors
///
/// Returns [`PersistenceError`] when the row cannot be written.
pub async fn bring_back(
    database: &Database,
    source: &LibrarySource<'_>,
) -> Result<bool, PersistenceError> {
    let known = sqlx::query(
        "update knowledge.removed_sources set brought_back_at = coalesce(brought_back_at, now())
         where tenant_ref = $1 and source_id = $2 and family = $3",
    )
    .bind(source.tenant_ref)
    .bind(source.source_id.to_string())
    .bind(source.family.as_str())
    .execute(database.pool())
    .await
    .map_err(PersistenceError::Query)?;
    Ok(known.rows_affected() > 0)
}

enum Decision {
    /// This request or a later one is applied already.
    Applied,
    /// The source came after the request.
    Later,
    Delete,
}

async fn decide(
    transaction: &mut Transaction<'_, Postgres>,
    source: &LibrarySource<'_>,
    requested_at: WireTimestamp,
) -> Result<Decision, PersistenceError> {
    // The second value is about a restored database, whose row can be missing or that of an earlier
    // removal.
    let (applied, only_later): (Option<bool>, bool) = sqlx::query_as(
        "select (select removed_at >= $4::timestamptz from knowledge.removed_sources
                 where tenant_ref = $1 and source_id = $2 and family = $3),
                coalesce((select min(created_at) > $4::timestamptz from knowledge.source_refs
                          where tenant_ref = $1 and source_document_id = $2
                            and owner_context = $5), false)",
    )
    .bind(source.tenant_ref)
    .bind(source.source_id.to_string())
    .bind(source.family.as_str())
    .bind(requested_at.to_string())
    .bind(source.owner_context())
    .fetch_one(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    Ok(match applied {
        Some(true) => Decision::Applied,
        Some(false) | None if only_later => Decision::Later,
        Some(false) | None => Decision::Delete,
    })
}

/// Waits for the writers of the source and keeps them out until the transaction ends.
///
/// A run that stores its result holds its row and then takes the lock of the source, so the rows of the
/// runs come first here too. The second look finds a run that was created before the lock was free. The
/// attempts are locked so that the deletion sees an answer that was being stored, and queues its blob.
async fn lock_rows(
    transaction: &mut Transaction<'_, Postgres>,
    source: &LibrarySource<'_>,
) -> Result<(), PersistenceError> {
    const RUNS: &str = "select 1 from knowledge.analysis_runs r
         join knowledge.source_refs s on s.source_ref_id = r.source_ref_id
         where s.tenant_ref = $1 and s.source_document_id = $2 and s.owner_context = $3
         order by r.run_id for update of r";
    const REVISIONS: &str = "select 1 from knowledge.source_refs s
         where s.tenant_ref = $1 and s.source_document_id = $2 and s.owner_context = $3
         order by s.source_ref_id for update of s";
    const ATTEMPTS: &str = "select 1 from knowledge.analysis_attempts a
         join knowledge.analysis_runs r on r.run_id = a.run_id
         join knowledge.source_refs s on s.source_ref_id = r.source_ref_id
         where s.tenant_ref = $1 and s.source_document_id = $2 and s.owner_context = $3
         order by a.run_id, a.ordinal for update of a";
    let source_id = source.source_id.to_string();
    lock(transaction, RUNS, source).await?;
    lock_source(transaction, source.tenant_ref, &source_id)
        .await
        .map_err(PersistenceError::Query)?;
    for rows in [REVISIONS, RUNS, ATTEMPTS] {
        lock(transaction, rows, source).await?;
    }
    Ok(())
}

async fn lock(
    transaction: &mut Transaction<'_, Postgres>,
    rows: &'static str,
    source: &LibrarySource<'_>,
) -> Result<(), PersistenceError> {
    sqlx::query(rows)
        .bind(source.tenant_ref)
        .bind(source.source_id.to_string())
        .bind(source.owner_context())
        .execute(&mut **transaction)
        .await
        .map_err(PersistenceError::Query)?;
    Ok(())
}

async fn guard(
    transaction: &mut Transaction<'_, Postgres>,
    source: &LibrarySource<'_>,
    requested_at: WireTimestamp,
) -> Result<(), PersistenceError> {
    sqlx::query(
        "insert into knowledge.removed_sources (tenant_ref, source_id, family, removed_at)
         values ($1, $2, $3, $4::timestamptz)
         on conflict (tenant_ref, source_id, family)
         do update set removed_at = excluded.removed_at, brought_back_at = null",
    )
    .bind(source.tenant_ref)
    .bind(source.source_id.to_string())
    .bind(source.family.as_str())
    .bind(requested_at.to_string())
    .execute(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    Ok(())
}
