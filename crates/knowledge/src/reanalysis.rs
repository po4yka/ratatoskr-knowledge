//! The repeated analysis of an item that is in the library already.
//!
//! A user asks for it, and Knowledge makes it from the text that it has: no owner service states the
//! source again, and none gets a fact about the result. `reanalysis_requests` has one row for each
//! operation and is the queue too. Until the new analysis is accepted, the one that is there stays.

mod input;

use std::time::Duration;

use ratatoskr_identifiers::OperationId;
use uuid::Uuid;

use crate::capture_operation::ReportCause;
use crate::family_pipeline::RepeatedRun;
use crate::repeat_runs::{open_repeat, wait_for};
use crate::search::lock_source;
use crate::{
    AnalysisIdentity, BlobError, BlobStore, CaptureEnd, CaptureOperation, CaptureOperations,
    Database, DeferReason, EventOutboxError, FamilyPipelineError, LibraryFamily, LlmProvider,
    PersistenceError, ProviderError, RepeatFailure,
};

/// Why a repeat was not taken.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReanalysisError {
    /// The tenant has no accepted analysis with this identity.
    #[error("the analysis does not exist")]
    NotFound,
    /// Knowledge-owned state could not be read or written.
    #[error(transparent)]
    Persistence(#[from] PersistenceError),
}

/// The repeats that users asked for.
#[derive(Debug)]
pub struct Reanalyses<'a> {
    database: &'a Database,
}

impl<'a> Reanalyses<'a> {
    /// Creates the store over the process-owned database.
    #[must_use]
    pub const fn new(database: &'a Database) -> Self {
        Self { database }
    }

    /// Queues a new analysis of the source of `analysis_id` for `operation_id`.
    ///
    /// It returns the operation that ends with the new analysis. That is another one when a repeat of
    /// the source is open already: the second click joins it. The same operation again changes nothing,
    /// also after its end. The text is the one that search shows, which can be newer than that of
    /// `analysis_id`.
    ///
    /// # Errors
    ///
    /// Returns [`ReanalysisError::NotFound`] for an unknown analysis and for one of another tenant, and
    /// [`ReanalysisError::Persistence`] for a database failure.
    pub async fn request(
        &self,
        tenant_ref: &str,
        analysis_id: Uuid,
        operation_id: Uuid,
    ) -> Result<Uuid, ReanalysisError> {
        let tenant = tenant_ref.parse().map_err(|_| ReanalysisError::NotFound)?;
        let operation = CaptureOperation {
            operation_id: OperationId(operation_id),
            tenant,
        };
        let mut transaction = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        // The deletion of a source takes its requests, and the report of their end stays.
        let known: bool = sqlx::query_scalar(
            "select exists (select 1 from knowledge.reanalysis_requests
                            where operation_id = $1 and tenant_ref = $2)
                 or exists (select 1 from knowledge.capture_operations
                            where operation_id = $1 and tenant_ref = $2
                              and reported_status is not null)",
        )
        .bind(operation_id)
        .bind(tenant_ref)
        .fetch_one(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        if known {
            return Ok(operation_id);
        }
        let source_id: String = sqlx::query_scalar(
            "select s.source_document_id from knowledge.analysis_outputs o
             join knowledge.analysis_runs r on r.run_id = o.run_id
             join knowledge.source_refs s on s.source_ref_id = r.source_ref_id
             where o.output_id = $1 and o.accepted and s.tenant_ref = $2",
        )
        .bind(analysis_id)
        .bind(tenant_ref)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?
        .ok_or(ReanalysisError::NotFound)?;
        lock_source(&mut transaction, tenant_ref, &source_id)
            .await
            .map_err(PersistenceError::Query)?;
        // The lock is held, so what is read here stays true until the commit.
        let (source_ref_id, contract_version): (Uuid, String) = sqlx::query_as(
            "select coalesce(d.source_ref_id, s.source_ref_id), r.contract_version
             from knowledge.analysis_outputs o
             join knowledge.analysis_runs r on r.run_id = o.run_id
             join knowledge.source_refs s on s.source_ref_id = r.source_ref_id
             left join knowledge.search_documents d
               on d.tenant_ref = s.tenant_ref and d.document_id::text = s.source_document_id
             where o.output_id = $1 and o.accepted
             order by d.source_ref_id = s.source_ref_id desc nulls last, d.updated_at desc
             limit 1",
        )
        .bind(analysis_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?
        .ok_or(ReanalysisError::NotFound)?;
        let open: Option<Uuid> = sqlx::query_scalar(
            "select operation_id from knowledge.reanalysis_requests
             where source_ref_id = $1 and ended_at is null",
        )
        .bind(source_ref_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        if let Some(open) = open {
            return Ok(open);
        }
        let family = LibraryFamily::of_contract(&contract_version)
            .ok_or(PersistenceError::InvalidAnalysisIdentity)?;
        let identity = AnalysisIdentity::of(family, source_ref_id);
        let run_id = open_repeat(&mut transaction, &identity).await?;
        wait_for(&mut transaction, &operation, run_id).await?;
        sqlx::query(
            "insert into knowledge.reanalysis_requests
                 (operation_id, tenant_ref, source_ref_id, run_id, correlation_id)
             values ($1, $2, $3, $4, 'operation:' || $1::uuid)",
        )
        .bind(operation_id)
        .bind(tenant_ref)
        .bind(source_ref_id)
        .bind(run_id)
        .execute(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        Ok(operation_id)
    }
}

/// A repeat that is due.
#[derive(Debug, Clone)]
struct DueRepeat {
    operation_id: Uuid,
    tenant_ref: String,
    source_ref_id: Uuid,
    run_id: Uuid,
    contract_version: String,
    /// Whether this is the last try.
    expires: bool,
}

/// Drives the repeats, one at a time.
#[derive(Debug)]
pub struct ReanalysisWorker<'a, P> {
    database: &'a Database,
    provider: &'a P,
    blobs: &'a BlobStore,
    context_characters: usize,
    provider_timeout: Duration,
}

impl<'a, P: LlmProvider> ReanalysisWorker<'a, P> {
    /// Creates a worker with the provider and the limits of the first analyses.
    #[must_use]
    pub const fn new(
        database: &'a Database,
        provider: &'a P,
        blobs: &'a BlobStore,
        context_characters: usize,
        provider_timeout: Duration,
    ) -> Self {
        Self {
            database,
            provider,
            blobs,
            context_characters,
            provider_timeout,
        }
    }

    /// Drives one repeat that is due, and returns whether there was one.
    ///
    /// A refusal of a spend limit or of the provider ends the repeat at once with that reason. A failure
    /// that can pass is tried again after the time that the repeat is old, between 15 seconds and 10
    /// minutes, until the repeat is one hour old.
    ///
    /// # Errors
    ///
    /// Returns [`EventOutboxError`] when the queue or the end of the operation cannot be written. The
    /// repeat then stays open.
    pub async fn step(&self) -> Result<bool, EventOutboxError> {
        let Some(due) = self.next().await? else {
            return Ok(false);
        };
        let operation = CaptureOperation {
            operation_id: OperationId(due.operation_id),
            tenant: due
                .tenant_ref
                .parse()
                .map_err(|_| EventOutboxError::InvalidFact)?,
        };
        let repeat = RepeatedRun {
            source_ref_id: due.source_ref_id,
            run_id: due.run_id,
        };
        // Boxed: the pipeline future is large.
        let outcome = Box::pin(self.analyse(&due.contract_version, repeat, &operation)).await;
        let operations = CaptureOperations::new(self.database);
        let end = match outcome {
            Ok(()) => CaptureEnd::Analysed,
            // The run is free now, so a cancel that came during the last call is confirmed here.
            Err(_) if operations.is_cancelled(&operation).await? => CaptureEnd::Cancelled,
            Err(error) => match failure(&error) {
                Some(failure) => CaptureEnd::NotRepeated(failure),
                None if due.expires => CaptureEnd::NotRepeated(RepeatFailure::ProviderUnavailable),
                None => {
                    self.postpone(due.operation_id).await?;
                    return Ok(true);
                }
            },
        };
        let cause = ReportCause::of_repeat(&operation)?;
        match operations.report(&operation, end, &cause).await {
            // The user deleted the item right after the analysis, which reported the end.
            Err(_) if self.is_gone(due.operation_id).await? => Ok(true),
            reported => reported.map(|()| true),
        }
    }

    async fn next(&self) -> Result<Option<DueRepeat>, PersistenceError> {
        let row: Option<(Uuid, String, Uuid, Uuid, String, bool)> = sqlx::query_as(
            "select q.operation_id, q.tenant_ref, q.source_ref_id, q.run_id, r.contract_version,
                    q.requested_at < now() - interval '1 hour'
             from knowledge.reanalysis_requests q
             join knowledge.analysis_runs r on r.run_id = q.run_id
             where q.ended_at is null and q.next_attempt_at <= now()
             order by q.next_attempt_at, q.operation_id
             limit 1",
        )
        .fetch_optional(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(row.map(
            |(operation_id, tenant_ref, source_ref_id, run_id, contract_version, expires)| {
                DueRepeat {
                    operation_id,
                    tenant_ref,
                    source_ref_id,
                    run_id,
                    contract_version,
                    expires,
                }
            },
        ))
    }

    async fn postpone(&self, operation_id: Uuid) -> Result<(), PersistenceError> {
        sqlx::query(
            "update knowledge.reanalysis_requests
             set next_attempt_at = now() + least(
                 greatest(now() - requested_at, interval '15 seconds'), interval '10 minutes')
             where operation_id = $1 and ended_at is null",
        )
        .bind(operation_id)
        .execute(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(())
    }

    async fn is_gone(&self, operation_id: Uuid) -> Result<bool, PersistenceError> {
        sqlx::query_scalar(
            "select not exists (select 1 from knowledge.reanalysis_requests where operation_id = $1)",
        )
        .bind(operation_id)
        .fetch_one(self.database.pool())
        .await
        .map_err(PersistenceError::Query)
    }
}

/// Why a repeat ends without an analysis, or nothing when a later try can succeed.
const fn failure(error: &FamilyPipelineError) -> Option<RepeatFailure> {
    if error.is_removed() {
        return Some(RepeatFailure::SourceRemoved);
    }
    Some(match error.defer_reason() {
        Some(DeferReason::Budget | DeferReason::Ceiling) => RepeatFailure::LimitReached,
        Some(DeferReason::Operator) => RepeatFailure::ProviderUnavailable,
        Some(DeferReason::OutputTruncated) => RepeatFailure::AnswerInvalid,
        None if error.is_permanent() => match error {
            FamilyPipelineError::Provider(ProviderError::Permanent) => {
                RepeatFailure::ProviderRefused
            }
            FamilyPipelineError::Invalid | FamilyPipelineError::Blob(BlobError::TooLarge) => {
                RepeatFailure::AnswerInvalid
            }
            _ => RepeatFailure::Other,
        },
        None => return None,
    })
}
