//! The runs of one source revision: which of them a delivery finds, and when a new one starts.
//!
//! The first run of an identity has the repeat number 0. A repeat that the user asked for, and an
//! article or a post that the user sends again after its analysis failed for good, have the next
//! number.

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::archive_context::archive_context_version;
use crate::runs::{MAX_RUN_ATTEMPTS, validate_version};
use crate::search::lock_source;
use crate::{
    AnalysisIdentity, AnalysisRun, CaptureOperation, Database, LibraryFamily, PersistenceError,
    note_context_version,
};

/// The run that an operation waits for.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SentRun {
    pub(crate) run_id: Uuid,
    /// Whether the user cancelled the operation already.
    pub(crate) cancelled: bool,
}

impl AnalysisIdentity {
    /// The identity that a run of `family` over the stored revision has today. This is the only place
    /// that names the versions.
    pub(crate) fn of(family: LibraryFamily, source_revision_id: Uuid) -> Self {
        let (prompt, context) = match family {
            LibraryFamily::Article => ("article_prompt_v1", "document_context_v1".to_owned()),
            LibraryFamily::Repository => {
                ("repository_prompt_v1", "repository_context_v1".to_owned())
            }
            LibraryFamily::Social => ("social_prompt_v1", "social_context_v1".to_owned()),
            LibraryFamily::AiArchiveConversation => {
                ("archive_prompt_v1", archive_context_version())
            }
            LibraryFamily::AiArchiveProject => (
                "archive_project_prompt_v1",
                "archive_project_context_v1".to_owned(),
            ),
            LibraryFamily::Note => ("note_prompt_v1", note_context_version()),
        };
        Self {
            source_revision_id,
            contract_version: family.contract_version().to_owned(),
            prompt_version: prompt.to_owned(),
            context_builder_version: context,
            model_policy: "family_default_v1".to_owned(),
        }
    }
}

/// A run of the identity `$1` to `$5`.
const OF_IDENTITY: &str = "source_ref_id = $1 and contract_version = $2 and prompt_version = $3
    and context_builder_version = $4 and model_policy = $5";

impl Database {
    /// Returns the run of a complete identity or creates it once.
    ///
    /// Of several runs it is the newest one with an accepted analysis, or else the newest one. So a
    /// repeated delivery never brings an older analysis back.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when identity validation or persistence fails.
    pub async fn create_run(
        &self,
        identity: &AnalysisIdentity,
    ) -> Result<AnalysisRun, PersistenceError> {
        let mut transaction = self.pool().begin().await.map_err(PersistenceError::Query)?;
        let id = find_or_create(&mut transaction, identity).await?;
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        Ok(AnalysisRun { id })
    }

    /// Returns the run that `operation` waits for, and records it.
    ///
    /// The user sent the source, so an analysis that failed for good is not the last word: the
    /// operation gets a new run. A later delivery of the same operation finds that run again, and an
    /// operation that ended or was cancelled starts none.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when identity validation or persistence fails, and
    /// [`PersistenceError::SourceRemoved`] when the source is gone.
    pub(crate) async fn run_of_send(
        &self,
        identity: &AnalysisIdentity,
        operation: &CaptureOperation,
    ) -> Result<SentRun, PersistenceError> {
        let mut transaction = self.pool().begin().await.map_err(PersistenceError::Query)?;
        lock_revision(&mut transaction, identity.source_revision_id).await?;
        let tenant_ref = operation.tenant.to_string();
        let known: Option<(Option<Uuid>, bool)> = sqlx::query_as(
            "select r.run_id, o.cancel_requested_at is not null or o.reported_status is not null
             from knowledge.capture_operations o
             left join knowledge.analysis_runs r
               on r.run_id = o.run_id and r.source_ref_id = $3
              and r.state not in ('persisted', 'indexed', 'completed')
             where o.tenant_ref = $1 and o.operation_id = $2",
        )
        .bind(&tenant_ref)
        .bind(operation.operation_id.0)
        .bind(identity.source_revision_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        let (own, over) = known.unwrap_or((None, false));
        let run_id = if let Some(own) = own {
            own
        } else {
            let found = find_or_create(&mut transaction, identity).await?;
            if !over && failed_for_good(&mut transaction, found).await? {
                open_repeat(&mut transaction, identity).await?
            } else {
                found
            }
        };
        let cancelled = wait_for(&mut transaction, operation, run_id).await?;
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        Ok(SentRun { run_id, cancelled })
    }
}

/// Takes the lock of the source that the stored revision belongs to.
async fn lock_revision(
    transaction: &mut Transaction<'_, Postgres>,
    source_ref_id: Uuid,
) -> Result<(), PersistenceError> {
    let (tenant_ref, source_id): (String, String) = sqlx::query_as(
        "select tenant_ref, source_document_id from knowledge.source_refs
         where source_ref_id = $1",
    )
    .bind(source_ref_id)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?
    .ok_or(PersistenceError::SourceRemoved)?;
    lock_source(transaction, &tenant_ref, &source_id)
        .await
        .map_err(PersistenceError::Query)
}

/// Records that `operation` waits for `run_id`. Returns whether it was already cancelled.
///
/// # Errors
///
/// A persistence error when the row cannot be written.
pub(crate) async fn wait_for(
    transaction: &mut Transaction<'_, Postgres>,
    operation: &CaptureOperation,
    run_id: Uuid,
) -> Result<bool, PersistenceError> {
    sqlx::query_scalar(
        "insert into knowledge.capture_operations (tenant_ref, operation_id, run_id)
         values ($1, $2, $3)
         on conflict (tenant_ref, operation_id) do update set run_id = excluded.run_id
         returning cancel_requested_at is not null",
    )
    .bind(operation.tenant.to_string())
    .bind(operation.operation_id.0)
    .bind(run_id)
    .fetch_one(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)
}

async fn find_or_create(
    transaction: &mut Transaction<'_, Postgres>,
    identity: &AnalysisIdentity,
) -> Result<Uuid, PersistenceError> {
    for value in [
        &identity.contract_version,
        &identity.prompt_version,
        &identity.context_builder_version,
        &identity.model_policy,
    ] {
        validate_version(value)?;
    }
    let newest: Option<Uuid> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select run_id from knowledge.analysis_runs where {OF_IDENTITY}
         order by state in ('persisted', 'indexed', 'completed') desc, repeat_number desc
         limit 1"
    )))
    .bind(identity.source_revision_id)
    .bind(&identity.contract_version)
    .bind(&identity.prompt_version)
    .bind(&identity.context_builder_version)
    .bind(&identity.model_policy)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    if let Some(newest) = newest {
        return Ok(newest);
    }
    sqlx::query_scalar(
        "insert into knowledge.analysis_runs (
            run_id, source_ref_id, contract_version, prompt_version,
            context_builder_version, model_policy
         ) values ($1, $2, $3, $4, $5, $6)
         on conflict (
            source_ref_id, contract_version, prompt_version,
            context_builder_version, model_policy, repeat_number
         ) do update set run_id = knowledge.analysis_runs.run_id
         returning run_id",
    )
    .bind(Uuid::now_v7())
    .bind(identity.source_revision_id)
    .bind(&identity.contract_version)
    .bind(&identity.prompt_version)
    .bind(&identity.context_builder_version)
    .bind(&identity.model_policy)
    .fetch_one(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)
}

/// Creates the next run of the identity. The caller holds the lock of the source.
///
/// # Errors
///
/// A persistence error when the row cannot be written.
pub(crate) async fn open_repeat(
    transaction: &mut Transaction<'_, Postgres>,
    identity: &AnalysisIdentity,
) -> Result<Uuid, PersistenceError> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "insert into knowledge.analysis_runs (
            source_ref_id, contract_version, prompt_version, context_builder_version, model_policy,
            run_id, repeat_number
         )
         select $1, $2, $3, $4, $5, $6, coalesce(max(repeat_number) + 1, 0)
         from knowledge.analysis_runs where {OF_IDENTITY}
         returning run_id"
    )))
    .bind(identity.source_revision_id)
    .bind(&identity.contract_version)
    .bind(&identity.prompt_version)
    .bind(&identity.context_builder_version)
    .bind(&identity.model_policy)
    .bind(Uuid::now_v7())
    .fetch_one(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)
}

/// Whether the run failed and the driver would not open it again (see `run_driver`).
async fn failed_for_good(
    transaction: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<bool, PersistenceError> {
    sqlx::query_scalar(
        "select exists (
             select 1 from knowledge.analysis_runs r
             join lateral (
                 select outcome from knowledge.analysis_attempts
                 where run_id = r.run_id order by ordinal desc limit 1
             ) newest on true
             where r.run_id = $1 and r.state = 'failed'
               and (newest.outcome <> 'transient_failure'
                    or (select count(*) from knowledge.analysis_attempts
                        where run_id = r.run_id and outcome <> 'transient_failure') >= $2))",
    )
    .bind(run_id)
    .bind(i64::from(MAX_RUN_ATTEMPTS))
    .fetch_one(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)
}
