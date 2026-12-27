//! The analysis of a captured post, and the end of the operation that its capture handed over.
//!
//! A delivery with an operation analyses the current revision of its post, also when a newer capture
//! took its place. It finds the analysis that exists, drives the one that waits, or starts it, so
//! every operation ends with its own delivery and a repeated post costs no second call.

use ratatoskr_event_envelope::EventEnvelope;
use ratatoskr_identifiers::OperationId;
use ratatoskr_social_contracts::SocialSourceSnapshot;
use uuid::Uuid;

use super::{FamilyPipeline, FamilyPipelineError, SNAPSHOT_OWNER, SearchFields};
use crate::analyzed_document::AnalyzedDocument;
use crate::capture_operation::{
    AnalysisFailure, CaptureEnd, CaptureOperation, CaptureOperations, ReportCause,
};
use crate::{
    AnalysisIdentity, BlobError, DeferredDeliveries, FamilyValidationError, LibraryFamily,
    LlmProvider, PersistenceError, ProviderError, SocialAnalysis, SourceInbox,
    SourceInboxAdmission, social_generation_request, validate_social_analysis,
};

/// The family of a waiting social delivery.
const FAMILY: &str = "social";

impl FamilyPipelineError {
    /// The cause of a permanent failure, for the owner of the captured post.
    const fn post_failure(&self) -> AnalysisFailure {
        match self {
            Self::NoText => AnalysisFailure::PostWithoutText,
            Self::Removed | Self::Persistence(PersistenceError::SourceRemoved) => {
                AnalysisFailure::SourceRemoved
            }
            Self::Provider(ProviderError::Permanent) => AnalysisFailure::ProviderRefused,
            Self::Invalid | Self::Blob(BlobError::TooLarge) => AnalysisFailure::AnswerInvalid,
            _ => AnalysisFailure::Other,
        }
    }
}

impl<P: LlmProvider> FamilyPipeline<'_, P> {
    /// Claims a captured or updated post, analyses its current revision once and ends the operation
    /// `operation_id` that a waiting user has. Returns the analysed revision, or nothing when there
    /// was nothing to analyse.
    ///
    /// A failure that a later delivery may repair leaves the operation running, except for a wait
    /// without a near end, which ends it with a warning.
    ///
    /// # Errors
    ///
    /// Returns [`FamilyPipelineError`] when the delivery cannot be claimed or the analysis fails.
    pub async fn accept_social(
        &self,
        envelope: &EventEnvelope,
        delivered: &SocialSourceSnapshot,
        operation_id: Option<OperationId>,
    ) -> Result<Option<SocialSourceSnapshot>, FamilyPipelineError> {
        let operation = operation_id.map(|operation_id| CaptureOperation {
            operation_id,
            tenant: delivered.owner,
        });
        let outcome = FamilyPipeline {
            database: self.database,
            provider: self.provider,
            blobs: self.blobs,
            provider_timeout: self.provider_timeout,
            operation: operation.as_ref(),
            work: self.work,
            repeat: self.repeat,
        }
        .analyse_delivery(envelope, delivered)
        .await;
        let outcome = match &operation {
            Some(operation) => self.end_operation(operation, envelope, outcome).await,
            None => outcome,
        };
        match outcome {
            // Nothing was analysed, and no later delivery would change that.
            Err(
                FamilyPipelineError::NoText
                | FamilyPipelineError::Removed
                | FamilyPipelineError::Persistence(PersistenceError::SourceRemoved)
                | FamilyPipelineError::Cancelled,
            ) => Ok(None),
            outcome => outcome,
        }
    }

    async fn analyse_delivery(
        &self,
        envelope: &EventEnvelope,
        delivered: &SocialSourceSnapshot,
    ) -> Result<Option<SocialSourceSnapshot>, FamilyPipelineError> {
        let inbox = SourceInbox::new(self.database);
        let event_id = envelope.event_id.0;
        let admission = inbox
            .accept_post(
                event_id,
                &envelope.event_type.to_wire(),
                delivered,
                self.operation.is_some(),
            )
            .await?;
        // Nobody waits for an old revision. A repeated delivery can be one that waited in the
        // database while a newer capture came, so it still sees to the current revision.
        if self.operation.is_none() && admission == SourceInboxAdmission::AcceptedHistorical {
            return Ok(None);
        }
        let (head, current) = inbox
            .social_head(delivered)
            .await?
            .ok_or(FamilyPipelineError::Removed)?;
        // A cancel ends only its own delivery, so one with an operation takes no other away.
        if self.operation.is_none() && head == event_id {
            DeferredDeliveries::new(self.database)
                .replace(
                    FAMILY,
                    &delivered.owner.to_string(),
                    &delivered.social_source_id.to_string(),
                    event_id,
                )
                .await?;
        }
        self.execute_social(&current).await?;
        Ok(Some(current))
    }

    /// Reports the end of `operation` when `outcome` is one.
    async fn end_operation(
        &self,
        operation: &CaptureOperation,
        envelope: &EventEnvelope,
        outcome: Result<Option<SocialSourceSnapshot>, FamilyPipelineError>,
    ) -> Result<Option<SocialSourceSnapshot>, FamilyPipelineError> {
        let operations = CaptureOperations::new(self.database);
        let cause = ReportCause::of_event(envelope)?;
        let end = match &outcome {
            Ok(_) => CaptureEnd::Analysed,
            // The run is free now, so a cancel that came during the last call is confirmed here
            // and not at the next delivery.
            Err(_) if operations.is_cancelled(operation).await? => {
                operations
                    .report(operation, CaptureEnd::Cancelled, &cause)
                    .await?;
                return Err(FamilyPipelineError::Cancelled);
            }
            Err(error) if error.defer_reason().is_some() => CaptureEnd::Deferred,
            Err(error) if error.is_permanent() => CaptureEnd::Failed(error.post_failure()),
            Err(_) => return outcome,
        };
        operations.report(operation, end, &cause).await?;
        outcome
    }

    /// Executes one social delivery already claimed by the durable inbox.
    ///
    /// # Errors
    ///
    /// Returns [`FamilyPipelineError`] for absent inbox state, provider, validation, or persistence failure.
    pub async fn execute_social_event(
        &self,
        inbox: &SourceInbox<'_>,
        event_id: Uuid,
    ) -> Result<SocialAnalysis, FamilyPipelineError> {
        let snapshot = inbox.social_snapshot(event_id).await?;
        self.execute_social(&snapshot).await
    }

    /// Executes one social snapshot revision idempotently.
    ///
    /// # Errors
    ///
    /// Returns [`FamilyPipelineError`] for a post without text, a cancelled operation, provider,
    /// validation, or persistence failure.
    pub async fn execute_social(
        &self,
        snapshot: &SocialSourceSnapshot,
    ) -> Result<SocialAnalysis, FamilyPipelineError> {
        if text_of(snapshot).trim().is_empty() {
            return Err(FamilyPipelineError::NoText);
        }
        let source = self
            .snapshot_source(
                SNAPSHOT_OWNER,
                snapshot.owner,
                &snapshot.social_source_id.to_string(),
                snapshot.content_digest.clone(),
                snapshot,
                "",
            )
            .await?;
        let run = match self.operation {
            Some(operation) if self.repeat.is_none() => {
                let identity = AnalysisIdentity::of(LibraryFamily::Social, source);
                let sent = self.database.run_of_send(&identity, operation).await?;
                if sent.cancelled {
                    return Err(FamilyPipelineError::Cancelled);
                }
                sent.run_id
            }
            _ => self.create_run(source, LibraryFamily::Social).await?,
        };
        let request = social_generation_request(snapshot)?;
        let value = self
            .execute_value(
                run,
                request,
                SearchFields {
                    title: format!("{} post", snapshot.platform.as_str()),
                    lead: text_of(snapshot).to_owned(),
                    body: text_of(snapshot).to_owned(),
                },
                AnalyzedDocument::of_social(snapshot),
                |value| {
                    validate_social_analysis(value, snapshot).and_then(|analysis| {
                        serde_json::to_value(analysis).map_err(|_| FamilyValidationError::Decode)
                    })
                },
            )
            .await?;
        serde_json::from_value(value).map_err(FamilyPipelineError::Contract)
    }
}

fn text_of(snapshot: &SocialSourceSnapshot) -> &str {
    snapshot.text.as_ref().map_or("", |text| text.as_str())
}
