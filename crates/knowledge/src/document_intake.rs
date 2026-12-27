//! Intake of `content.document.extracted.v1` facts into article analysis (XR-021 CONTRACTS.md
//! S09).

use ratatoskr_document_contracts::{ContentDocumentExtracted, Document};
use ratatoskr_event_envelope::{EventEnvelope, EventPayload as _};
use ratatoskr_identifiers::{DocumentId, TenantRef};

use crate::nul_text::clean_strings;
use crate::removed_sources::admits;
use crate::social_removal::capture_instant;
use crate::{
    AnalysisFailure, AnalysisIdentity, ArticlePipeline, ArticleValidationError, BlobError,
    BlobStore, CaptureEnd, CaptureOperation, CaptureOperations, ContextError, Database,
    DeferReason, EventOutboxError, GenerationRequest, LlmProvider, PersistenceError, PipelineError,
    PreparedContext, ProviderError, ReportCause, SourceReference, build_generation_request,
    prepare_context,
};

const PRODUCER: &str = "ratatoskr-extractor";

/// Result of accepting one extracted-document event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocumentIntakeOutcome {
    /// The document was registered and analysed by this call.
    Analysed,
    /// The same document revision already had an analysis; no provider call was made.
    AlreadyAnalysed,
    /// The operation of the capture was cancelled: the document is registered and no further
    /// provider call was made for it.
    Cancelled,
    /// The user removed the document from the library after this fact was made: nothing is left of it.
    Removed,
}

/// Why an extracted-document event was refused or could not be completed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DocumentIntakeError {
    /// The envelope is not a `content.document.extracted.v1` fact.
    #[error("the event is not an extracted-document fact")]
    UnsupportedEvent,
    /// The envelope was not produced by the extractor.
    #[error("the extracted-document fact has an unexpected producer")]
    WrongProducer,
    /// The envelope names no tenant, so the document has no owner.
    #[error("the extracted-document fact carries no tenant")]
    MissingTenant,
    /// The payload does not satisfy the published contract.
    #[error("the extracted-document payload is invalid")]
    InvalidPayload,
    /// Knowledge-owned state could not be written.
    #[error(transparent)]
    Persistence(#[from] PersistenceError),
    /// The document cannot be rendered into a provider context.
    #[error(transparent)]
    Context(#[from] ContextError),
    /// The provider request could not be built.
    #[error(transparent)]
    Request(#[from] ArticleValidationError),
    /// The article analysis failed.
    #[error(transparent)]
    Analysis(#[from] PipelineError),
    /// The end of the operation could not be queued.
    #[error(transparent)]
    Report(#[from] EventOutboxError),
}

impl DocumentIntakeError {
    /// Whether redelivering the same event can never succeed after this failure.
    ///
    /// A fact that is not a valid extracted document, a document that cannot be rendered into a
    /// context or a request, and an analysis that failed for good are properties of the delivery;
    /// a storage failure, a timeout and a transient provider failure are not.
    #[must_use]
    pub const fn is_permanent(&self) -> bool {
        match self {
            Self::UnsupportedEvent
            | Self::WrongProducer
            | Self::MissingTenant
            | Self::InvalidPayload
            | Self::Context(_)
            | Self::Request(_) => true,
            Self::Persistence(error) => error.is_permanent(),
            Self::Analysis(error) => error.is_permanent(),
            Self::Report(error) => error.is_permanent(),
        }
    }

    /// The cause of a permanent failure, for the run and for the owner of the capture.
    const fn failure(&self) -> AnalysisFailure {
        match self {
            Self::Context(ContextError::Empty) => AnalysisFailure::DocumentEmpty,
            Self::Context(
                ContextError::BudgetTooSmall
                | ContextError::NoBlockFits
                | ContextError::TooManyBlocks,
            ) => AnalysisFailure::DocumentTooLarge,
            Self::Analysis(PipelineError::Provider(ProviderError::Permanent)) => {
                AnalysisFailure::ProviderRefused
            }
            Self::Analysis(PipelineError::Invalid | PipelineError::Blob(BlobError::TooLarge)) => {
                AnalysisFailure::AnswerInvalid
            }
            _ => AnalysisFailure::Other,
        }
    }

    /// What the analysis waits for when it waits for something without a near end: an operator or
    /// the next window of a spent budget.
    #[must_use]
    pub const fn defer_reason(&self) -> Option<DeferReason> {
        match self {
            Self::Analysis(error) => error.defer_reason(),
            _ => None,
        }
    }
}

/// Registers extracted documents and runs the article analysis over them.
#[derive(Debug)]
pub struct DocumentIntake<'a> {
    database: &'a Database,
    context_characters: usize,
    provider_timeout: std::time::Duration,
}

impl<'a> DocumentIntake<'a> {
    /// Creates an intake over Knowledge-owned storage with its context and call budgets.
    #[must_use]
    pub const fn new(
        database: &'a Database,
        context_characters: usize,
        provider_timeout: std::time::Duration,
    ) -> Self {
        Self {
            database,
            context_characters,
            provider_timeout,
        }
    }

    /// Accepts one extracted-document envelope and analyses its document once.
    ///
    /// The source is registered under the extractor's context with the extractor-owned Document
    /// IR blob as its provenance, the run identity is fixed by the document revision, and a
    /// redelivery of a document that already has its analysis makes no provider call.
    ///
    /// When the capture handed its operation over, the call that ends the analysis also ends the
    /// operation. A failure that a later delivery may repair leaves the operation running, except
    /// for a wait without a near end, which ends it with a warning.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentIntakeError`] when the envelope is refused or the analysis fails.
    pub async fn accept<P: LlmProvider>(
        &self,
        envelope: &EventEnvelope,
        provider: &P,
        blobs: &BlobStore,
    ) -> Result<DocumentIntakeOutcome, DocumentIntakeError> {
        if envelope.event_type.to_wire() != ContentDocumentExtracted::EVENT_TYPE {
            return Err(DocumentIntakeError::UnsupportedEvent);
        }
        if envelope.producer.as_str() != PRODUCER {
            return Err(DocumentIntakeError::WrongProducer);
        }
        let tenant = envelope
            .tenant_id
            .ok_or(DocumentIntakeError::MissingTenant)?;
        let payload = envelope
            .payload_as::<ContentDocumentExtracted>()
            .map_err(|_| DocumentIntakeError::InvalidPayload)?;
        payload
            .validate()
            .map_err(|_| DocumentIntakeError::InvalidPayload)?;
        let made = capture_instant(envelope.event_id.0, envelope.occurred_at);
        let Some(operation_id) = payload.operation_id else {
            return self
                .admit_and_analyse(tenant, &payload, made, None, provider, blobs)
                .await;
        };
        let operation = CaptureOperation {
            operation_id,
            tenant,
        };
        let outcome = self
            .admit_and_analyse(tenant, &payload, made, Some(&operation), provider, blobs)
            .await;
        self.end_operation(&operation, envelope, outcome).await
    }

    /// Reports the end of `operation` when `outcome` is one.
    async fn end_operation(
        &self,
        operation: &CaptureOperation,
        envelope: &EventEnvelope,
        outcome: Result<DocumentIntakeOutcome, DocumentIntakeError>,
    ) -> Result<DocumentIntakeOutcome, DocumentIntakeError> {
        let operations = CaptureOperations::new(self.database);
        let cause = ReportCause::of_event(envelope)?;
        let end = match &outcome {
            Ok(DocumentIntakeOutcome::Cancelled) => CaptureEnd::Cancelled,
            Ok(DocumentIntakeOutcome::Removed) => {
                CaptureEnd::Failed(AnalysisFailure::SourceRemoved)
            }
            Ok(_) => CaptureEnd::Analysed,
            // The run is free now, so a cancel that came during the last call is confirmed here
            // and not at the next delivery.
            Err(_) if operations.is_cancelled(operation).await? => {
                operations
                    .report(operation, CaptureEnd::Cancelled, &cause)
                    .await?;
                return Ok(DocumentIntakeOutcome::Cancelled);
            }
            Err(error) if error.defer_reason().is_some() => CaptureEnd::Deferred,
            Err(error) if error.is_permanent() => CaptureEnd::Failed(error.failure()),
            Err(_) => return outcome,
        };
        operations.report(operation, end, &cause).await?;
        outcome
    }

    /// Analyses the document unless the user removed it from the library after the fact was made at
    /// `made`. A later fact brings it back: the extractor makes one only when the page was sent again.
    async fn admit_and_analyse<P: LlmProvider>(
        &self,
        tenant: TenantRef,
        payload: &ContentDocumentExtracted,
        made: jiff::Timestamp,
        operation: Option<&CaptureOperation>,
        provider: &P,
        blobs: &BlobStore,
    ) -> Result<DocumentIntakeOutcome, DocumentIntakeError> {
        let mut transaction = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        let admitted = admits(
            &mut transaction,
            &tenant.to_string(),
            &payload.document.document_id.to_string(),
            Some(made),
        )
        .await
        .map_err(PersistenceError::Query)?;
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        if !admitted {
            return Ok(DocumentIntakeOutcome::Removed);
        }
        match self
            .analyse(tenant, payload, operation, provider, blobs)
            .await
        {
            Err(
                DocumentIntakeError::Persistence(PersistenceError::SourceRemoved)
                | DocumentIntakeError::Analysis(PipelineError::Persistence(
                    PersistenceError::SourceRemoved,
                )),
            ) => Ok(DocumentIntakeOutcome::Removed),
            outcome => outcome,
        }
    }

    async fn analyse<P: LlmProvider>(
        &self,
        tenant: TenantRef,
        payload: &ContentDocumentExtracted,
        operation: Option<&CaptureOperation>,
        provider: &P,
        blobs: &BlobStore,
    ) -> Result<DocumentIntakeOutcome, DocumentIntakeError> {
        let source = self
            .database
            .register_source(&SourceReference {
                tenant,
                owner_context: PRODUCER.to_owned(),
                ai_archive_id: String::new(),
                document_id: payload.document.document_id,
                content_digest: payload.document.content_digest.clone(),
                source_blob: payload.document_blob.clone(),
            })
            .await?;
        let run = self
            .database
            .create_run(&AnalysisIdentity {
                source_revision_id: source.id,
                contract_version: "article_v1".to_owned(),
                prompt_version: "article_prompt_v1".to_owned(),
                context_builder_version: "document_context_v1".to_owned(),
                model_policy: "family_default_v1".to_owned(),
            })
            .await?;
        if let Some(operation) = operation
            && CaptureOperations::new(self.database)
                .wait_for(operation, run.id)
                .await?
        {
            return Ok(DocumentIntakeOutcome::Cancelled);
        }
        let state: String =
            sqlx::query_scalar("select state from knowledge.analysis_runs where run_id = $1")
                .bind(run.id)
                .fetch_one(self.database.pool())
                .await
                .map_err(PersistenceError::Query)?;
        if matches!(state.as_str(), "persisted" | "indexed" | "completed") {
            return Ok(DocumentIntakeOutcome::AlreadyAnalysed);
        }
        // The source row is the identity of the document: when it was registered under another
        // document id (an extractor from before the identity became derived, XR-021 CONTRACTS.md
        // R5-02 rule 4), the analysis and the search document keep that first id.
        let stored_document_id: String = sqlx::query_scalar(
            "select source_document_id from knowledge.source_refs where source_ref_id = $1",
        )
        .bind(source.id)
        .fetch_one(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        let (document, context, request) =
            match self.prepare(&payload.document, &stored_document_id) {
                Ok(prepared) => prepared,
                Err(error) => {
                    if error.is_permanent() {
                        self.database
                            .refuse_run(run.id, error.failure().code())
                            .await?;
                    }
                    return Err(error);
                }
            };
        match ArticlePipeline::new(self.database, provider, blobs, self.provider_timeout)
            .for_operation(operation)
            .execute(run.id, request, &context, &document)
            .await
        {
            Ok(_) => Ok(DocumentIntakeOutcome::Analysed),
            Err(PipelineError::Cancelled) => Ok(DocumentIntakeOutcome::Cancelled),
            Err(error) => Err(error.into()),
        }
    }

    /// The document as it is stored, with the context and the request for the provider.
    fn prepare(
        &self,
        document: &Document,
        stored_document_id: &str,
    ) -> Result<(Document, PreparedContext, GenerationRequest), DocumentIntakeError> {
        let mut document = without_nul_text(document)?;
        document.document_id =
            DocumentId::parse(stored_document_id).map_err(|_| PersistenceError::InvalidSource)?;
        let context = prepare_context(&document, self.context_characters)?;
        let request = build_generation_request(&context)?;
        Ok((document, context, request))
    }
}

/// The document that is analysed, searched and stored: the text of the fact without U+0000.
fn without_nul_text(document: &Document) -> Result<Document, DocumentIntakeError> {
    let mut value = serde_json::to_value(document).map_err(PersistenceError::Encode)?;
    clean_strings(&mut value);
    serde_json::from_value(value).map_err(|_| DocumentIntakeError::InvalidPayload)
}
