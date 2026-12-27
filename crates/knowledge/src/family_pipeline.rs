//! Durable execution and search projection for repository, social, and archive analyses.

mod social;

use std::future::Future;
use std::pin::Pin;

use ratatoskr_ai_archive_contracts::{
    AiArchiveAnalysisCompleted, AiArchiveSubject, AiConversation, AiProject,
};
use ratatoskr_github_contracts::{
    ReadmeRevision, RepositoryAnalysisCompleted, RepositoryAnalysisRequested,
};
use ratatoskr_identifiers::{
    BlobRef, ContentDigest, DigestAlgorithm, DocumentId, EntityRef, Extensions, TenantRef,
    WireTimestamp,
};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use crate::analyzed_document::AnalyzedDocument;
use crate::archive_context::{archive_context, archive_search_text};
use crate::blob_registry::lock_and_verify;
use crate::capture_operation::CaptureOperation;
use crate::nul_text::without_nul;
use crate::repository_analysis::repository_digest;
use crate::run_driver::{DriveFailure, Rejected, RunDriver};
use crate::search::{SearchDocumentProjection, show_output};
use crate::{
    AnalysisIdentity, AnalysisWork, BlobError, BlobStore, Database, DeferReason, EventCause,
    EventOutboxError, FamilyValidationError, GenerationRequest, LibraryFamily, LlmProvider,
    NoteAnalysis, NoteRevision, PersistenceError, ProviderError, RepositoryAnalysis,
    RepositoryAnalysisAdmission, RepositoryAnalysisConsumer, RepositoryAnalysisError, SourceInbox,
    SourceInboxError, SourceReference, archive_generation_request,
    archive_project_generation_request, note_generation_request, repository_generation_request,
    validate_archive_analysis, validate_archive_project_analysis, validate_note_analysis,
    validate_repository_analysis,
};

/// The owner of a repository, whether the analysed revision has a README or not.
const REPOSITORY_OWNER: &str = "ratatoskr-github";
/// The context of a source whose snapshot arrives in an event.
const SNAPSHOT_OWNER: &str = "ratatoskr-knowledge";

/// Authorized byte resolver for a GitHub-owned README reference.
///
/// The resolver is a boundary adapter. It may call only the GitHub service's documented blob
/// endpoint; Knowledge never reads another bounded context's database or fetches GitHub URLs.
pub trait RepositoryReadmeResolver: Send + Sync {
    /// Resolves exactly the supplied immutable README reference.
    fn read_readme<'a>(
        &'a self,
        reference: &'a BlobRef,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, RepositoryReadmeError>> + Send + 'a>>;
}

/// Safe repository README retrieval failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RepositoryReadmeError {
    /// The referenced source bytes cannot currently be resolved.
    #[error("the repository README source is unavailable")]
    Unavailable,
    /// The resolver returned bytes that do not match the immutable reference.
    #[error("the repository README source is corrupt")]
    Integrity,
}

/// Durable family-analysis execution failure without source contents.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FamilyPipelineError {
    /// Knowledge-owned state could not be written.
    #[error("the family analysis state could not be persisted")]
    Persistence(#[from] PersistenceError),
    /// Raw source or response storage failed.
    #[error("the family analysis blob could not be stored")]
    Blob(#[from] BlobError),
    /// The provider failed.
    #[error("the family analysis provider failed")]
    Provider(#[from] ProviderError),
    /// The provider response is not valid for the requested family.
    #[error("the family analysis response is invalid")]
    Invalid,
    /// The provider request exceeded its finite deadline.
    #[error("the family analysis provider timed out")]
    Timeout,
    /// A contract snapshot could not be encoded or decoded.
    #[error("the family analysis contract could not be encoded")]
    Contract(#[from] serde_json::Error),
    /// Inbox state could not be loaded safely.
    #[error("the family source inbox could not be read")]
    Inbox(#[from] SourceInboxError),
    /// A GitHub README could not be acquired from its authorized source owner.
    #[error(transparent)]
    RepositorySource(#[from] RepositoryReadmeError),
    /// The immutable family source identity is invalid.
    #[error("the family analysis source identity is invalid")]
    Source,
    /// Another executor holds the analysis run or advanced it; a later delivery may succeed.
    #[error("the family analysis run is held by another executor")]
    Conflict,
    /// The post has no text, so there is nothing to analyse.
    #[error("the post has no text to analyse")]
    NoText,
    /// The source has no current revision: its owner removed it.
    #[error("the source was removed")]
    Removed,
    /// The user cancelled the operation that this drive works for. The run keeps its state.
    #[error("the operation was cancelled")]
    Cancelled,
    /// The end of the operation could not be reported.
    #[error(transparent)]
    Report(#[from] EventOutboxError),
}

impl FamilyPipelineError {
    /// Whether a later delivery of the same source can never succeed after this failure.
    ///
    /// This is the rule of the families that are redelivered without a budget. A response that
    /// stayed invalid after its repair, a provider failure other than a transient one, a source
    /// identity or contract snapshot that cannot be built and a corrupt README leave the run
    /// failed or the input unusable for good. A timeout, a run held by another executor, an
    /// unavailable README and a storage failure may recover.
    #[must_use]
    pub const fn is_permanent(&self) -> bool {
        match self {
            Self::Persistence(error) => error.is_permanent(),
            Self::Blob(error) => error.is_permanent(),
            Self::Provider(error) => error.is_permanent(),
            Self::Inbox(error) => error.is_permanent(),
            Self::Report(error) => error.is_permanent(),
            Self::Invalid
            | Self::NoText
            | Self::Removed
            | Self::Contract(_)
            | Self::Source
            | Self::RepositorySource(RepositoryReadmeError::Integrity) => true,
            Self::Timeout | Self::Conflict | Self::Cancelled | Self::RepositorySource(_) => false,
        }
    }

    /// Whether the source is not in the library any more: its owner or the user removed it.
    #[must_use]
    pub const fn is_removed(&self) -> bool {
        matches!(
            self,
            Self::Removed | Self::Persistence(PersistenceError::SourceRemoved)
        )
    }

    /// What the analysis waits for when the provider refused it without a near end.
    #[must_use]
    pub const fn defer_reason(&self) -> Option<DeferReason> {
        match self {
            Self::Provider(error) => error.defer_reason(),
            _ => None,
        }
    }
}

impl From<DriveFailure> for FamilyPipelineError {
    fn from(failure: DriveFailure) -> Self {
        match failure {
            DriveFailure::Persistence(error) => Self::Persistence(error),
            DriveFailure::Blob(error) => Self::Blob(error),
            DriveFailure::Provider(error) => Self::Provider(error),
            DriveFailure::Invalid => Self::Invalid,
            DriveFailure::Timeout => Self::Timeout,
            DriveFailure::Conflict => Self::Conflict,
            DriveFailure::Cancelled => Self::Cancelled,
        }
    }
}

impl From<RepositoryAnalysisError> for FamilyPipelineError {
    /// A request that can never be stored is a source error; the database or the outbox failing
    /// stays a persistence error so the delivery is redelivered instead of settled.
    fn from(error: RepositoryAnalysisError) -> Self {
        match error {
            RepositoryAnalysisError::Persistence(error)
            | RepositoryAnalysisError::Outbox(EventOutboxError::Persistence(error))
                if !error.is_permanent() =>
            {
                Self::Persistence(error)
            }
            _ => Self::Source,
        }
    }
}

/// Result of executing a repository request, including at-most-once terminal fact creation.
#[derive(Debug, Clone)]
pub struct RepositoryAnalysisExecution {
    /// Persisted, validated repository analysis.
    pub analysis: RepositoryAnalysis,
    /// Completion fact to publish through the transactional outbox, if this call linked it.
    pub completion: Option<RepositoryAnalysisCompleted>,
}

/// Result of executing one published archive conversation, including its producer-linkable
/// completion fact.
#[derive(Debug, Clone)]
pub struct ArchiveAnalysisExecution {
    /// Grounded analysis persisted for this immutable conversation revision.
    pub analysis: crate::ArchiveAnalysis,
    /// Completion naming precisely the archive subject revision that was analysed.
    pub completion: AiArchiveAnalysisCompleted,
}

/// Durable, idempotent family-analysis worker.
#[derive(Debug)]
pub struct FamilyPipeline<'a, P> {
    database: &'a Database,
    provider: &'a P,
    blobs: &'a BlobStore,
    provider_timeout: std::time::Duration,
    operation: Option<&'a CaptureOperation>,
    work: AnalysisWork,
    /// The run of a repeat that the user asked for. Without one, the revision finds its own.
    repeat: Option<RepeatedRun>,
}

/// A run that exists already, with the revision that it analyses.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RepeatedRun {
    pub(crate) source_ref_id: Uuid,
    pub(crate) run_id: Uuid,
}

impl<'a, P: LlmProvider> FamilyPipeline<'a, P> {
    /// Creates a worker. `provider` must be composed with [`crate::ControlledProvider`] in
    /// production so every family shares the same durable budget ledger.
    #[must_use]
    pub const fn new(
        database: &'a Database,
        provider: &'a P,
        blobs: &'a BlobStore,
        provider_timeout: std::time::Duration,
    ) -> Self {
        Self {
            database,
            provider,
            blobs,
            provider_timeout,
            operation: None,
            work: AnalysisWork::New,
            repeat: None,
        }
    }

    /// The same worker for the one run of a repeat, which belongs to `operation`.
    pub(crate) const fn repeating(
        self,
        repeat: RepeatedRun,
        operation: &'a CaptureOperation,
    ) -> Self {
        Self {
            repeat: Some(repeat),
            operation: Some(operation),
            ..self
        }
    }

    /// The same worker, whose calls are paid by the spend limit of `work`.
    #[must_use]
    pub const fn for_work(self, work: AnalysisWork) -> Self {
        Self { work, ..self }
    }

    /// Executes one archive delivery already claimed by the durable inbox.
    ///
    /// # Errors
    ///
    /// Returns [`FamilyPipelineError`] for absent inbox state, provider, validation, or persistence failure.
    pub async fn execute_archive_event(
        &self,
        inbox: &SourceInbox<'_>,
        event_id: Uuid,
    ) -> Result<ArchiveAnalysisExecution, FamilyPipelineError> {
        let source = inbox.archive_conversation(event_id).await?;
        let analysis = self
            .execute_archive_with_provenance(
                &source.conversation,
                &source.provenance.ai_archive_id.to_string(),
            )
            .await?;
        Ok(ArchiveAnalysisExecution {
            analysis,
            completion: AiArchiveAnalysisCompleted {
                ai_archive_id: source.provenance.ai_archive_id,
                owner: source.conversation.owner,
                subject: AiArchiveSubject::Conversation {
                    ai_conversation_id: source.conversation.ai_conversation_id,
                },
                content_digest: source.conversation.content_digest,
                completed_at: WireTimestamp::now(),
                extensions: Extensions::new(),
            },
        })
    }

    /// Executes one conversation revision idempotently.
    ///
    /// # Errors
    ///
    /// Returns [`FamilyPipelineError`] for provider, validation, or persistence failure.
    pub async fn execute_archive(
        &self,
        conversation: &AiConversation,
    ) -> Result<crate::ArchiveAnalysis, FamilyPipelineError> {
        self.execute_archive_with_provenance(conversation, "").await
    }

    async fn execute_archive_with_provenance(
        &self,
        conversation: &AiConversation,
        ai_archive_id: &str,
    ) -> Result<crate::ArchiveAnalysis, FamilyPipelineError> {
        let source = self
            .snapshot_source(
                SNAPSHOT_OWNER,
                conversation.owner,
                &conversation.ai_conversation_id.to_string(),
                conversation.content_digest.clone(),
                conversation,
                ai_archive_id,
            )
            .await?;
        let run = self
            .create_run(source, LibraryFamily::AiArchiveConversation)
            .await?;
        let context = archive_context(conversation);
        let request = archive_generation_request(&context)?;
        let title = conversation.title.as_ref().map_or_else(
            || "AI conversation".to_owned(),
            |title| title.as_str().to_owned(),
        );
        // The prompt context (`archive_context`) is evidence for the model; the search document is
        // the conversation's own text.
        let (lead, body) = archive_search_text(conversation);
        let value = self
            .execute_value(
                run,
                request,
                SearchFields { title, lead, body },
                AnalyzedDocument::of_conversation(conversation, &context),
                |value| {
                    validate_archive_analysis(value, &context).and_then(|analysis| {
                        serde_json::to_value(analysis).map_err(|_| FamilyValidationError::Decode)
                    })
                },
            )
            .await?;
        serde_json::from_value(value).map_err(FamilyPipelineError::Contract)
    }

    /// Executes one archive project delivery already claimed by the durable inbox.
    ///
    /// # Errors
    ///
    /// Returns [`FamilyPipelineError`] for absent inbox state, provider, validation, or persistence failure.
    pub async fn execute_archive_project_event(
        &self,
        inbox: &SourceInbox<'_>,
        event_id: Uuid,
    ) -> Result<crate::ArchiveProjectAnalysis, FamilyPipelineError> {
        let source = inbox.archive_project(event_id).await?;
        self.execute_project(
            &source.project,
            source.provenance.owner,
            source.content_digest,
            &source.provenance.ai_archive_id.to_string(),
        )
        .await
    }

    /// Executes one project revision idempotently.
    pub(crate) async fn execute_project(
        &self,
        project: &AiProject,
        owner: TenantRef,
        digest: ContentDigest,
        ai_archive_id: &str,
    ) -> Result<crate::ArchiveProjectAnalysis, FamilyPipelineError> {
        let source_ref = self
            .snapshot_source(
                SNAPSHOT_OWNER,
                owner,
                &project.ai_project_id.to_string(),
                digest,
                project,
                ai_archive_id,
            )
            .await?;
        let run = self
            .create_run(source_ref, LibraryFamily::AiArchiveProject)
            .await?;
        let request = archive_project_generation_request(project)?;
        let title = project.title.as_str().to_owned();
        let lead = project
            .description
            .as_ref()
            .map_or_else(String::new, |value| value.as_str().to_owned());
        let body = project
            .instructions
            .as_ref()
            .map_or_else(|| lead.clone(), |value| value.as_str().to_owned());
        let value = self
            .execute_value(
                run,
                request,
                SearchFields { title, lead, body },
                AnalyzedDocument::of_project(project),
                |value| {
                    validate_archive_project_analysis(value, project).and_then(|analysis| {
                        serde_json::to_value(analysis).map_err(|_| FamilyValidationError::Decode)
                    })
                },
            )
            .await?;
        serde_json::from_value(value).map_err(FamilyPipelineError::Contract)
    }

    /// Executes one note revision idempotently: one run for each `(file_id, revision)`.
    ///
    /// The source reference names the blob of `ratatoskr-notes`; Knowledge keeps the
    /// analyzed text only with the accepted output.
    ///
    /// # Errors
    ///
    /// Returns [`FamilyPipelineError`] for provider, validation, or persistence failure.
    pub async fn execute_note(
        &self,
        note: &NoteRevision,
    ) -> Result<NoteAnalysis, FamilyPipelineError> {
        let note = &NoteRevision {
            path: without_nul(&note.path),
            text: without_nul(&note.text),
            ..note.clone()
        };
        let source = self
            .external_source(
                note.tenant,
                &note.file_id.to_string(),
                note.blob.digest.clone(),
                note.blob.clone(),
            )
            .await?;
        let run = self.create_run(source, LibraryFamily::Note).await?;
        let request = note_generation_request(note)?;
        let fields = SearchFields {
            title: note.title(),
            lead: note.lead(),
            body: note.text.clone(),
        };
        let title = fields.title.clone();
        let value = self
            .execute_value(
                run,
                request,
                fields,
                AnalyzedDocument::of_note(note),
                |value| {
                    validate_note_analysis(value, &note.text).and_then(|analysis| {
                        serde_json::to_value(analysis).map_err(|_| FamilyValidationError::Decode)
                    })
                },
            )
            .await?;
        // A rename keeps the revision, so the run and its projection exist already: the title
        // follows the latest change.
        for table in ["search_documents", "search_projection_inputs"] {
            // The table name comes from the fixed array above.
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "update knowledge.{table} set title = $2
                 where source_ref_id = $1 and title <> $2"
            )))
            .bind(source)
            .bind(&title)
            .execute(self.database.pool())
            .await
            .map_err(PersistenceError::Query)?;
        }
        serde_json::from_value(value).map_err(FamilyPipelineError::Contract)
    }

    /// Accepts and executes one repository request using an authorized README resolver.
    ///
    /// # Errors
    ///
    /// Returns [`FamilyPipelineError`] for invalid request/source identity, README acquisition,
    /// provider, validation, or persistence failure.
    pub async fn execute_repository<R: RepositoryReadmeResolver>(
        &self,
        request: &RepositoryAnalysisRequested,
        cause: &EventCause,
        resolver: &R,
    ) -> Result<RepositoryAnalysisExecution, FamilyPipelineError> {
        let consumer = RepositoryAnalysisConsumer::new(self.database);
        if consumer.is_removed(request).await? {
            return Err(FamilyPipelineError::Removed);
        }
        let _admission: RepositoryAnalysisAdmission = consumer.accept(request, cause).await?;
        let (readme, source) = match &request.source_revision.readme {
            ReadmeRevision::Present { content_ref } => {
                let bytes = resolver.read_readme(content_ref).await?;
                verify_readme(content_ref, &bytes)?;
                let text =
                    String::from_utf8(bytes).map_err(|_| RepositoryReadmeError::Integrity)?;
                (
                    Some(without_nul(&text)),
                    self.external_source(
                        request.owner,
                        &request.repository_id.to_string(),
                        repository_digest(request)?,
                        content_ref.clone(),
                    )
                    .await?,
                )
            }
            ReadmeRevision::Absent { .. } => {
                let source = self
                    .snapshot_source(
                        REPOSITORY_OWNER,
                        request.owner,
                        &request.repository_id.to_string(),
                        repository_digest(request)?,
                        request,
                        "",
                    )
                    .await?;
                (None, source)
            }
            _ => return Err(FamilyPipelineError::Source),
        };
        let run = self.create_run(source, LibraryFamily::Repository).await?;
        let analysis = self
            .analyse_repository(run, request, readme.as_deref())
            .await?;
        let result_ref = EntityRef::parse(&format!("analysis:{run}"))
            .map_err(|_| FamilyPipelineError::Source)?;
        let completion = consumer.complete(request, result_ref).await?;
        Ok(RepositoryAnalysisExecution {
            analysis,
            completion,
        })
    }

    /// Drives `run` over the revision that `request` names, and answers no request.
    pub(crate) async fn analyse_repository(
        &self,
        run: Uuid,
        request: &RepositoryAnalysisRequested,
        readme: Option<&str>,
    ) -> Result<RepositoryAnalysis, FamilyPipelineError> {
        let request_json = repository_generation_request(request, readme)?;
        let full_name = request.repository_attributes.repository_full_name.as_str();
        let lead = request
            .repository_attributes
            .description
            .as_ref()
            .map_or_else(String::new, |value| value.as_str().to_owned());
        let body = readme.map_or_else(|| lead.clone(), str::to_owned);
        let value = self
            .execute_value(
                run,
                request_json,
                SearchFields {
                    title: full_name.to_owned(),
                    lead,
                    body,
                },
                AnalyzedDocument::of_repository(&request.repository_attributes, readme),
                |value| {
                    validate_repository_analysis(value, request, readme).and_then(|analysis| {
                        serde_json::to_value(analysis).map_err(|_| FamilyValidationError::Decode)
                    })
                },
            )
            .await?;
        serde_json::from_value(value).map_err(FamilyPipelineError::Contract)
    }

    /// Registers a snapshot that Knowledge stores of a source of `owner_context`.
    async fn snapshot_source<T: serde::Serialize>(
        &self,
        owner_context: &str,
        tenant: TenantRef,
        source_id: &str,
        digest: ContentDigest,
        snapshot: &T,
        ai_archive_id: &str,
    ) -> Result<Uuid, FamilyPipelineError> {
        if let Some(repeat) = self.repeat {
            return Ok(repeat.source_ref_id);
        }
        let bytes = serde_json::to_vec(snapshot)?;
        let blob = self.blobs.store_raw(&bytes).await?;
        let document_id = DocumentId::parse(source_id).map_err(|_| FamilyPipelineError::Source)?;
        Ok(self
            .database
            .register_snapshot_source(
                &SourceReference {
                    tenant,
                    owner_context: owner_context.to_owned(),
                    ai_archive_id: ai_archive_id.to_owned(),
                    document_id,
                    content_digest: digest,
                    source_blob: blob,
                },
                self.blobs,
                &bytes,
            )
            .await?
            .id)
    }

    async fn external_source(
        &self,
        tenant: TenantRef,
        source_id: &str,
        digest: ContentDigest,
        blob: BlobRef,
    ) -> Result<Uuid, FamilyPipelineError> {
        if let Some(repeat) = self.repeat {
            return Ok(repeat.source_ref_id);
        }
        let owner_context = blob.owner_service.as_str().to_owned();
        self.register_source(tenant, source_id, digest, &owner_context, "", blob)
            .await
    }

    async fn register_source(
        &self,
        tenant: TenantRef,
        source_id: &str,
        digest: ContentDigest,
        owner_context: &str,
        ai_archive_id: &str,
        blob: BlobRef,
    ) -> Result<Uuid, FamilyPipelineError> {
        let document_id = DocumentId::parse(source_id).map_err(|_| FamilyPipelineError::Source)?;
        Ok(self
            .database
            .register_source(&SourceReference {
                tenant,
                owner_context: owner_context.to_owned(),
                ai_archive_id: ai_archive_id.to_owned(),
                document_id,
                content_digest: digest,
                source_blob: blob,
            })
            .await?
            .id)
    }

    async fn create_run(
        &self,
        source_ref: Uuid,
        family: LibraryFamily,
    ) -> Result<Uuid, FamilyPipelineError> {
        if let Some(repeat) = self.repeat {
            return Ok(repeat.run_id);
        }
        let identity = AnalysisIdentity::of(family, source_ref);
        Ok(self.database.create_run(&identity).await?.id)
    }

    /// Drives the run to an accepted output, resuming it from its durable state.
    async fn execute_value<F>(
        &self,
        run_id: Uuid,
        mut request: GenerationRequest,
        fields: SearchFields,
        document: AnalyzedDocument,
        validate: F,
    ) -> Result<serde_json::Value, FamilyPipelineError>
    where
        F: Fn(&serde_json::Value) -> Result<serde_json::Value, FamilyValidationError>,
    {
        request.work = self.work;
        let driver = RunDriver {
            database: self.database,
            provider: self.provider,
            blobs: self.blobs,
            provider_timeout: self.provider_timeout,
            model_policy: "family_default_v1",
            operation: self.operation,
        };
        let fields = &fields;
        let document = &serde_json::to_value(document)?;
        let value = driver
            .drive(
                run_id,
                request,
                |bytes| {
                    let rejected = |code| Rejected { code, class: None };
                    let value =
                        serde_json::from_slice(bytes).map_err(|_| rejected("json_syntax"))?;
                    validate(&value).map_err(|error| rejected(validation_code(error)))
                },
                |value, raw| self.persist(run_id, value, raw, fields, document),
            )
            .await?;
        self.show_again(run_id, fields).await?;
        Ok(value)
    }

    /// Shows the stored output of a source that has an earlier content again. Its run is finished,
    /// so nothing else would replace the entry of the content between.
    async fn show_again(
        &self,
        run_id: Uuid,
        fields: &SearchFields,
    ) -> Result<(), PersistenceError> {
        let mut tx = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        let hidden: Option<Uuid> = sqlx::query_scalar(
            "select o.output_id from knowledge.analysis_outputs o
             join knowledge.analysis_runs r on r.run_id = o.run_id
             where o.run_id = $1 and o.accepted and not exists (
                 select 1 from knowledge.search_documents d where d.source_ref_id = r.source_ref_id)
             order by o.output_id desc limit 1",
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(PersistenceError::Query)?;
        if let Some(output_id) = hidden {
            project(&mut tx, run_id, output_id, fields).await?;
        }
        tx.commit().await.map_err(PersistenceError::Query)
    }

    async fn persist(
        &self,
        run_id: Uuid,
        result: serde_json::Value,
        raw: BlobRef,
        fields: &SearchFields,
        document: &serde_json::Value,
    ) -> Result<(), DriveFailure> {
        let raw_value = serde_json::to_value(&raw).map_err(PersistenceError::Encode)?;
        let mut tx = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        lock_and_verify(&mut tx, self.blobs, &raw, None).await?;
        let output_id = Uuid::now_v7();
        sqlx::query("insert into knowledge.analysis_outputs (output_id, run_id, result, raw_response, document) values ($1, $2, $3, $4, $5)")
            .bind(output_id).bind(run_id).bind(result).bind(raw_value).bind(document).execute(&mut *tx).await.map_err(PersistenceError::Query)?;
        let changed = sqlx::query("update knowledge.analysis_runs set state = 'persisted', updated_at = now() where run_id = $1 and state = 'schema_validated'")
            .bind(run_id).execute(&mut *tx).await.map_err(PersistenceError::Query)?;
        if changed.rows_affected() != 1 {
            return Err(DriveFailure::Conflict);
        }
        project(&mut tx, run_id, output_id, fields).await?;
        tx.commit().await.map_err(PersistenceError::Query)?;
        Ok(())
    }
}

/// Makes one accepted output the search entry of its source.
async fn project(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: Uuid,
    output_id: Uuid,
    fields: &SearchFields,
) -> Result<(), PersistenceError> {
    let (source_ref_id, tenant_ref, owner_context, document_id): (Uuid, String, String, String) =
        sqlx::query_as(
            "select s.source_ref_id, s.tenant_ref, s.owner_context, s.source_document_id
             from knowledge.analysis_runs r
             join knowledge.source_refs s on s.source_ref_id = r.source_ref_id
             where r.run_id = $1",
        )
        .bind(run_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(PersistenceError::Query)?;
    let projection = SearchDocumentProjection {
        source_ref_id,
        latest_output_id: output_id,
        tenant_ref,
        owner_context,
        document_id: Uuid::parse_str(&document_id).map_err(|_| PersistenceError::InvalidSource)?,
        title: fields.title.clone(),
        lead: fields.lead.clone(),
        body: fields.body.clone(),
    };
    show_output(tx, &projection)
        .await
        .map_err(PersistenceError::Query)
}

#[derive(Debug)]
struct SearchFields {
    title: String,
    lead: String,
    body: String,
}

fn verify_readme(reference: &BlobRef, bytes: &[u8]) -> Result<(), RepositoryReadmeError> {
    if reference.owner_service.as_str() != REPOSITORY_OWNER
        || reference.media_type.as_str() != "text/markdown"
        || reference.length_bytes
            != u64::try_from(bytes.len()).map_err(|_| RepositoryReadmeError::Integrity)?
        || !matches!(reference.digest.algorithm, DigestAlgorithm::Sha256)
        || hex::encode(Sha256::digest(bytes)) != reference.digest.hex.as_str()
    {
        return Err(RepositoryReadmeError::Integrity);
    }
    Ok(())
}

/// The closed code of an attempt. The repair states the rule that belongs to it.
const fn validation_code(error: FamilyValidationError) -> &'static str {
    match error {
        FamilyValidationError::Schema | FamilyValidationError::Structural => "schema",
        FamilyValidationError::Decode => "decode",
        FamilyValidationError::Citation => "message_id",
        FamilyValidationError::Excerpt => "excerpt",
        FamilyValidationError::Evidence => "evidence",
        FamilyValidationError::Text(fault) => fault.code(),
    }
}
