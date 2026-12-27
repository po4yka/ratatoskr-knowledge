//! The operation of a capture, which lasts until the analysis of its document or post ends.
//!
//! The extractor hands an operation over with `operation_id` in `content.document.extracted.v1`, and
//! a social service in `social.source.captured.v1` or `social.source.updated.v1`. From then on
//! Knowledge ends it: one row for each operation holds the run it waits for, a cancel that was asked
//! for and the one status that was reported. The row and the report commit together.
//!
//! A cancel stops the delivery of its own operation and not the run. Another capture of the same
//! document or post has its own delivery, which drives the run on.

use ratatoskr_document_contracts::ContentDocumentExtracted;
use ratatoskr_event_envelope::{CommandEnvelope, EventEnvelope, EventPayload as _};
use ratatoskr_identifiers::{EntityRef, OperationId, TenantRef};
use ratatoskr_operation_contracts::OperationReported;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::notification::raise_analysis_ready;
use crate::run_lock::RunLock;
use crate::{Database, EventOutbox, EventOutboxError, OutboxFact, OutboxSubject, PersistenceError};

/// One operation that a capture handed to Knowledge, or that a user asked to cancel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureOperation {
    /// The operation that Platform issued.
    pub operation_id: OperationId,
    /// The owner of the operation.
    pub tenant: TenantRef,
}

/// The message that a report answers.
#[derive(Debug, Clone)]
pub struct ReportCause {
    correlation_id: EntityRef,
    causation_id: EntityRef,
    /// What a person captured, for the text of a warning.
    captured: &'static str,
}

impl ReportCause {
    /// The document or social event that is being processed.
    ///
    /// # Errors
    ///
    /// Returns [`EventOutboxError::InvalidFact`] if the reference cannot be formed.
    pub fn of_event(envelope: &EventEnvelope) -> Result<Self, EventOutboxError> {
        Self::new(
            &envelope.correlation_id,
            &format!("event:{}", envelope.event_id.0),
            if envelope.event_type.to_wire() == ContentDocumentExtracted::EVENT_TYPE {
                "document"
            } else {
                "post"
            },
        )
    }

    /// The cancel command that is being processed.
    ///
    /// # Errors
    ///
    /// Returns [`EventOutboxError::InvalidFact`] if the reference cannot be formed.
    pub fn of_command(envelope: &CommandEnvelope) -> Result<Self, EventOutboxError> {
        Self::new(
            &envelope.correlation_id,
            &format!("command:{}", envelope.command_id.0),
            "source",
        )
    }

    /// A repeat that the user asked for with `operation`. The request came over HTTP, so the operation
    /// is all that it answers.
    pub(crate) fn of_repeat(operation: &CaptureOperation) -> Result<Self, EventOutboxError> {
        let reference = format!("operation:{}", operation.operation_id.0);
        let correlation =
            EntityRef::parse(&reference).map_err(|_| EventOutboxError::InvalidFact)?;
        Self::new(&correlation, &reference, "source")
    }

    fn new(
        correlation_id: &EntityRef,
        causation: &str,
        captured: &'static str,
    ) -> Result<Self, EventOutboxError> {
        Ok(Self {
            correlation_id: correlation_id.clone(),
            causation_id: EntityRef::parse(causation).map_err(|_| EventOutboxError::InvalidFact)?,
            captured,
        })
    }
}

/// Why the analysis of a capture will not come, as far as a person can tell the causes apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnalysisFailure {
    /// The document has no content.
    DocumentEmpty,
    /// The document does not fit the configured size of the context.
    DocumentTooLarge,
    /// The post has no text.
    PostWithoutText,
    /// The source was removed before its analysis.
    SourceRemoved,
    /// The provider refused the content.
    ProviderRefused,
    /// The answers of the provider were not usable.
    AnswerInvalid,
    /// Any other cause.
    Other,
}

impl AnalysisFailure {
    /// The code of the run, and of the warning after `knowledge.analysis.`.
    pub(crate) const fn code(self) -> &'static str {
        match self {
            Self::DocumentEmpty => "document_empty",
            Self::DocumentTooLarge => "document_too_large",
            Self::PostWithoutText => "post_without_text",
            Self::SourceRemoved => "source_removed",
            Self::ProviderRefused => "provider_refused",
            Self::AnswerInvalid => "answer_invalid",
            Self::Other => "failed",
        }
    }

    fn message(self, captured: &str) -> String {
        let cause = match self {
            Self::DocumentEmpty => "it has no content to analyse",
            Self::DocumentTooLarge => "it is too large to analyse",
            Self::PostWithoutText => "it has no text to analyse",
            Self::SourceRemoved => return format!("The {captured} was removed and not analysed."),
            Self::ProviderRefused => "the AI provider refused it",
            Self::AnswerInvalid => "the AI provider gave no usable answer",
            Self::Other => "it could not be analysed",
        };
        format!("The {captured} is stored, but {cause}.")
    }
}

/// How the analysis of a capture ended for its operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaptureEnd {
    /// The document or post has an accepted analysis.
    Analysed,
    /// The analysis failed for good; what was captured stays.
    Failed(AnalysisFailure),
    /// The analysis waits for a budget or an operator, which has no near end. It still comes.
    Deferred,
    /// The user cancelled the operation.
    Cancelled,
    /// The repeat that the user asked for gave no analysis. The one that was there stays.
    NotRepeated(RepeatFailure),
}

/// Why a repeat gave no new analysis, as far as a person can tell the causes apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepeatFailure {
    /// A spend limit refused the call.
    LimitReached,
    /// The provider did not answer in time, or only an operator can make it answer.
    ProviderUnavailable,
    /// The provider refused the content.
    ProviderRefused,
    /// The answers of the provider were not usable.
    AnswerInvalid,
    /// The source was removed meanwhile.
    SourceRemoved,
    /// Any other cause.
    Other,
}

impl RepeatFailure {
    /// The part of the error code after `knowledge.reanalysis.`, the text for a person, and whether
    /// the same repeat can succeed later.
    const fn told(self) -> (&'static str, &'static str, bool) {
        match self {
            Self::LimitReached => (
                "limit_reached",
                "The spend limit for the AI provider is reached, so the item was not analysed again.",
                true,
            ),
            Self::ProviderUnavailable => (
                "provider_unavailable",
                "The AI provider is not available, so the item was not analysed again.",
                true,
            ),
            Self::ProviderRefused => (
                "provider_refused",
                "The AI provider refused the item, so it was not analysed again.",
                false,
            ),
            Self::AnswerInvalid => (
                "answer_invalid",
                "The AI provider gave no usable answer, so the item was not analysed again.",
                true,
            ),
            Self::SourceRemoved => (
                "source_removed",
                "The item was removed and not analysed again.",
                false,
            ),
            Self::Other => ("failed", "The item could not be analysed again.", false),
        }
    }
}

impl CaptureEnd {
    const fn status(self) -> &'static str {
        match self {
            Self::Analysed => "succeeded",
            Self::Failed(_) | Self::Deferred => "partially_succeeded",
            Self::Cancelled => "cancelled",
            Self::NotRepeated(_) => "failed",
        }
    }

    fn warnings(self, captured: &str) -> serde_json::Value {
        match self {
            Self::Analysed | Self::Cancelled | Self::NotRepeated(_) => serde_json::json!([]),
            Self::Failed(failure) => serde_json::json!([{
                "code": format!("knowledge.analysis.{}", failure.code()),
                "message": failure.message(captured)
            }]),
            Self::Deferred => serde_json::json!([{
                "code": "knowledge.analysis.deferred",
                "message": format!(
                    "The {captured} is stored. Its analysis is deferred and comes later."
                )
            }]),
        }
    }

    fn error(self) -> Option<serde_json::Value> {
        let Self::NotRepeated(failure) = self else {
            return None;
        };
        let (code, message, retryable) = failure.told();
        Some(serde_json::json!({
            "code": format!("knowledge.reanalysis.{code}"), "message": message,
            "retryable": retryable
        }))
    }
}

/// The operations that wait for an analysis, over Knowledge's owned storage.
#[derive(Debug)]
pub struct CaptureOperations<'a> {
    database: &'a Database,
}

impl<'a> CaptureOperations<'a> {
    /// Creates the store over the process-owned database.
    #[must_use]
    pub const fn new(database: &'a Database) -> Self {
        Self { database }
    }

    /// Whether a cancel of `operation` was recorded.
    ///
    /// # Errors
    ///
    /// A persistence error when the row cannot be read.
    pub(crate) async fn is_cancelled(
        &self,
        operation: &CaptureOperation,
    ) -> Result<bool, PersistenceError> {
        sqlx::query_scalar(
            "select exists (select 1 from knowledge.capture_operations
             where tenant_ref = $1 and operation_id = $2 and cancel_requested_at is not null)",
        )
        .bind(operation.tenant.to_string())
        .bind(operation.operation_id.0)
        .fetch_one(self.database.pool())
        .await
        .map_err(PersistenceError::Query)
    }

    /// Records a cancel, and reports it when no call is running for the operation.
    ///
    /// An operation whose capture did not arrive yet is recorded and not reported: it may belong
    /// to another service. A cancel after the report changes nothing. While a call runs, the
    /// delivery that made it reports the end.
    ///
    /// # Errors
    ///
    /// Returns [`EventOutboxError`] when the cancel or the report cannot be written.
    pub async fn cancel(
        &self,
        operation: &CaptureOperation,
        cause: &ReportCause,
    ) -> Result<(), EventOutboxError> {
        let recorded: Option<(Option<Uuid>,)> = sqlx::query_as(
            "insert into knowledge.capture_operations as o
                 (tenant_ref, operation_id, cancel_requested_at)
             values ($1, $2, now())
             on conflict (tenant_ref, operation_id) do update
                 set cancel_requested_at = coalesce(o.cancel_requested_at, now())
                 where o.reported_status is null
                    or (o.reported_status = $3 and o.ready_raised_at is null)
             returning run_id",
        )
        .bind(operation.tenant.to_string())
        .bind(operation.operation_id.0)
        .bind(CaptureEnd::Deferred.status())
        .fetch_optional(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        let Some((Some(run_id),)) = recorded else {
            return Ok(());
        };
        // An analysis that waits is due now: its handler sees the cancel, makes no call and ends.
        sqlx::query(
            "update knowledge.deferred_deliveries set next_attempt_at = now()
             where tenant_ref = $1 and operation_id = $2",
        )
        .bind(operation.tenant.to_string())
        .bind(operation.operation_id.0)
        .execute(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        // The executor of a run holds this lock, and looks for a cancel after it lets go.
        let Some(lock) = RunLock::acquire(self.database, run_id).await? else {
            return Ok(());
        };
        let reported = self.report(operation, CaptureEnd::Cancelled, cause).await;
        lock.release().await;
        reported
    }

    /// Ends `operation` with one report. A second report of the same operation is dropped, but an
    /// analysis that comes after a deferral raises one `analysis_ready` notification.
    ///
    /// # Errors
    ///
    /// Returns [`EventOutboxError`] when the report cannot be written.
    pub async fn report(
        &self,
        operation: &CaptureOperation,
        end: CaptureEnd,
        cause: &ReportCause,
    ) -> Result<(), EventOutboxError> {
        let outbox = EventOutbox::new(self.database);
        let mut transaction = outbox.begin().await?;
        Self::report_in(&mut transaction, operation, end, cause).await?;
        outbox.commit(transaction).await
    }

    /// [`Self::report`] inside the transaction of the caller.
    ///
    /// # Errors
    ///
    /// Returns [`EventOutboxError`] when the report cannot be written.
    pub(crate) async fn report_in(
        transaction: &mut Transaction<'_, Postgres>,
        operation: &CaptureOperation,
        end: CaptureEnd,
        cause: &ReportCause,
    ) -> Result<(), EventOutboxError> {
        let tenant = operation.tenant.to_string();
        let operation_id = operation.operation_id.0;
        // A repeat is a queue row too, and it ends with its operation.
        sqlx::query(
            "update knowledge.reanalysis_requests set ended_at = now()
             where operation_id = $1 and tenant_ref = $2 and ended_at is null",
        )
        .bind(operation_id)
        .bind(&tenant)
        .execute(&mut **transaction)
        .await
        .map_err(PersistenceError::Query)?;
        let first = sqlx::query(
            "insert into knowledge.capture_operations as o
                 (tenant_ref, operation_id, reported_status)
             values ($1, $2, $3)
             on conflict (tenant_ref, operation_id) do update
                 set reported_status = excluded.reported_status
                 where o.reported_status is null",
        )
        .bind(&tenant)
        .bind(operation_id)
        .bind(end.status())
        .execute(&mut **transaction)
        .await
        .map_err(PersistenceError::Query)?;
        let first = first.rows_affected() == 1;
        let aggregate_id = EntityRef::parse(&format!("operation:{operation_id}"))
            .map_err(|_| EventOutboxError::InvalidFact)?;
        let mut results = Vec::new();
        if end == CaptureEnd::Analysed {
            let (output, reported): (Uuid, String) = sqlx::query_as(
                "select a.output_id, o.reported_status from knowledge.capture_operations o
                 join knowledge.analysis_outputs a on a.run_id = o.run_id and a.accepted
                 where o.tenant_ref = $1 and o.operation_id = $2",
            )
            .bind(&tenant)
            .bind(operation_id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(PersistenceError::Query)?;
            // The operation ended before its analysis did, so only a notification can still tell
            // the user. A failure for good has no later delivery that could come here.
            if !first && reported == CaptureEnd::Deferred.status() {
                let news = sqlx::query(
                    "update knowledge.capture_operations set ready_raised_at = now()
                     where tenant_ref = $1 and operation_id = $2 and ready_raised_at is null",
                )
                .bind(&tenant)
                .bind(operation_id)
                .execute(&mut **transaction)
                .await
                .map_err(PersistenceError::Query)?;
                if news.rows_affected() == 1 {
                    raise_analysis_ready(transaction, operation.tenant, aggregate_id, output)
                        .await?;
                }
                return Ok(());
            }
            results.push(serde_json::json!({
                "result_kind": "knowledge.analysis",
                "target": format!("analysis:{output}"),
            }));
        }
        if !first {
            return Ok(());
        }
        let mut report = serde_json::json!({
            "operation_id": operation.operation_id,
            "status": end.status(),
            "results": results,
            "warnings": end.warnings(cause.captured),
        });
        if let (Some(fields), Some(error)) = (report.as_object_mut(), end.error()) {
            fields.insert("error".to_owned(), error);
        }
        let report: OperationReported =
            serde_json::from_value(report).map_err(|_| EventOutboxError::InvalidFact)?;
        report
            .validate()
            .map_err(|_| EventOutboxError::InvalidFact)?;
        let fact = OutboxFact {
            subject: OutboxSubject::OperationReported,
            tenant: operation.tenant,
            aggregate_id,
            correlation_id: cause.correlation_id.clone(),
            causation_id: Some(cause.causation_id.clone()),
            payload: serde_json::to_value(&report).map_err(|_| EventOutboxError::InvalidFact)?,
            dedupe_key: format!("operation:{tenant}:{operation_id}"),
        };
        EventOutbox::enqueue_in(transaction, &fact).await?;
        Ok(())
    }
}
