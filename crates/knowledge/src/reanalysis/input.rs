//! The input of a repeat, made again from what Knowledge stored with the first analysis.

use ratatoskr_ai_archive_contracts::{AiConversation, AiProject};
use ratatoskr_document_contracts::Document;
use ratatoskr_github_contracts::{
    ReadmeRevision, RepositoryAnalysisAttributes, RepositoryAnalysisRequested,
};
use ratatoskr_identifiers::{BlobRef, ContentDigest, TenantRef};
use ratatoskr_social_contracts::SocialSourceSnapshot;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use super::ReanalysisWorker;
use crate::analyzed_document::AnalyzedDocument;
use crate::family_pipeline::RepeatedRun;
use crate::{
    AnalysisWork, ArticlePipeline, CaptureOperation, FamilyPipeline, FamilyPipelineError,
    LibraryFamily, LlmProvider, NoteRevision, PersistenceError, PipelineError,
    build_generation_request, prepare_context,
};

/// The stored revision of a repeat.
struct Revision {
    owner: TenantRef,
    source_id: String,
    ai_archive_id: String,
    digest: ContentDigest,
    blob: BlobRef,
    /// The document of the newest accepted analysis. Every analysis of the revision has the same text.
    document: Value,
}

type RevisionRow = (String, String, String, String, Value, Value);

impl From<PipelineError> for FamilyPipelineError {
    fn from(error: PipelineError) -> Self {
        match error {
            PipelineError::Persistence(error) => Self::Persistence(error),
            PipelineError::Provider(error) => Self::Provider(error),
            PipelineError::Blob(error) => Self::Blob(error),
            PipelineError::Invalid => Self::Invalid,
            PipelineError::Timeout => Self::Timeout,
            PipelineError::Conflict => Self::Conflict,
            PipelineError::Cancelled => Self::Cancelled,
        }
    }
}

impl<P: LlmProvider> ReanalysisWorker<'_, P> {
    /// Drives the run of `repeat` to an accepted analysis.
    pub(super) async fn analyse(
        &self,
        contract_version: &str,
        repeat: RepeatedRun,
        operation: &CaptureOperation,
    ) -> Result<(), FamilyPipelineError> {
        let family =
            LibraryFamily::of_contract(contract_version).ok_or(FamilyPipelineError::Source)?;
        let revision = self.revision(repeat).await?;
        let pipeline = FamilyPipeline::new(
            self.database,
            self.provider,
            self.blobs,
            self.provider_timeout,
        )
        .for_work(AnalysisWork::New)
        .repeating(repeat, operation);
        match family {
            LibraryFamily::Article => self.article(revision, repeat, operation).await?,
            LibraryFamily::Repository => {
                let readme = revision.text_of("readme")?;
                let request = self.repository(&revision).await?;
                // Without its README the answer would be about another text.
                let named = matches!(
                    request.source_revision.readme,
                    ReadmeRevision::Present { .. }
                );
                if named != readme.is_some() {
                    return Err(FamilyPipelineError::Source);
                }
                pipeline
                    .analyse_repository(repeat.run_id, &request, readme.as_deref())
                    .await?;
            }
            LibraryFamily::Social => {
                let post: SocialSourceSnapshot = self.snapshot(&revision).await?;
                pipeline.execute_social(&post).await?;
            }
            LibraryFamily::AiArchiveConversation => {
                let conversation: AiConversation = self.snapshot(&revision).await?;
                pipeline.execute_archive(&conversation).await?;
            }
            LibraryFamily::AiArchiveProject => {
                let project: AiProject = self.snapshot(&revision).await?;
                let Revision {
                    owner,
                    digest,
                    ai_archive_id,
                    ..
                } = revision;
                pipeline
                    .execute_project(&project, owner, digest, &ai_archive_id)
                    .await?;
            }
            LibraryFamily::Note => {
                pipeline.execute_note(&revision.note()?).await?;
            }
        }
        Ok(())
    }

    async fn revision(&self, repeat: RepeatedRun) -> Result<Revision, FamilyPipelineError> {
        let row: Option<RevisionRow> = sqlx::query_as(
            "select s.tenant_ref, s.source_document_id, s.ai_archive_id, s.content_digest_hex,
                    s.source_blob, o.document
             from knowledge.source_refs s
             join knowledge.analysis_runs r on r.source_ref_id = s.source_ref_id
             join knowledge.analysis_outputs o on o.run_id = r.run_id and o.accepted
             where s.source_ref_id = $1
             order by o.created_at desc limit 1",
        )
        .bind(repeat.source_ref_id)
        .fetch_optional(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        // Only a deletion takes an accepted analysis away.
        let (owner, source_id, ai_archive_id, digest, blob, document) =
            row.ok_or(FamilyPipelineError::Removed)?;
        Ok(Revision {
            owner: owner.parse().map_err(|_| FamilyPipelineError::Source)?,
            source_id,
            ai_archive_id,
            digest: serde_json::from_value(json!({"algorithm": "sha256", "hex": digest}))?,
            blob: serde_json::from_value(blob)?,
            document,
        })
    }

    async fn article(
        &self,
        revision: Revision,
        repeat: RepeatedRun,
        operation: &CaptureOperation,
    ) -> Result<(), FamilyPipelineError> {
        let document = revision.article()?;
        // The text had an accepted analysis, so only another configuration can refuse it now.
        let context = prepare_context(&document, self.context_characters)
            .map_err(|_| FamilyPipelineError::Source)?;
        let request =
            build_generation_request(&context).map_err(|_| FamilyPipelineError::Source)?;
        ArticlePipeline::new(
            self.database,
            self.provider,
            self.blobs,
            self.provider_timeout,
        )
        .for_operation(Some(operation))
        .execute(repeat.run_id, request, &context, &document)
        .await?;
        Ok(())
    }

    /// The source as its owner stated it. Knowledge keeps the revisions of these families itself.
    async fn snapshot<T: DeserializeOwned>(
        &self,
        revision: &Revision,
    ) -> Result<T, FamilyPipelineError> {
        let bytes = self.blobs.read(&revision.blob).await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// The request that named this revision. It is read and not answered again.
    async fn repository(
        &self,
        revision: &Revision,
    ) -> Result<RepositoryAnalysisRequested, FamilyPipelineError> {
        let row: Option<(uuid::Uuid, i64, Value, Value, String)> = sqlx::query_as(
            "select request_id, github_repository_numeric_id, source_revision,
                    repository_attributes, idempotency_digest_hex
             from knowledge.repository_analysis_requests
             where tenant_ref = $1 and repository_id::text = $2 and content_digest_hex = $3
             order by requested_at desc, request_id desc limit 1",
        )
        .bind(revision.owner.to_string())
        .bind(&revision.source_id)
        .bind(revision.digest.hex.as_str())
        .fetch_optional(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        let (request_id, numeric_id, source_revision, attributes, idempotency) =
            row.ok_or(FamilyPipelineError::Source)?;
        let attributes: RepositoryAnalysisAttributes = serde_json::from_value(attributes)?;
        Ok(serde_json::from_value(json!({
            "owner": revision.owner, "repository_id": revision.source_id,
            "github_repository_numeric_id": numeric_id, "request_id": request_id,
            "source_revision": source_revision, "repository_attributes": attributes,
            "requested_contract": "repository_analysis",
            "idempotency_key": {"algorithm": "sha256", "hex": idempotency}
        }))?)
    }
}

impl Revision {
    /// The Document IR of the article, from its stored blocks.
    fn article(&self) -> Result<Document, FamilyPipelineError> {
        let field = |name: &str| self.document.get(name).cloned().unwrap_or_default();
        let mut blocks = field("blocks");
        for block in blocks.as_array_mut().into_iter().flatten() {
            if let Some(fields) = block.as_object_mut() {
                fields.remove("in_context");
            }
        }
        // Only an address of the web is stored. The context of the model has none.
        let address = match field("source_url") {
            Value::Null => format!("document:{}", self.source_id).into(),
            address => address,
        };
        Ok(serde_json::from_value(json!({
            "document_id": self.source_id, "source_address": address,
            "content_digest": self.digest, "title": field("title"), "language": field("language"),
            "blocks": blocks, "provenance": []
        }))?)
    }

    fn note(&self) -> Result<NoteRevision, FamilyPipelineError> {
        let title = self
            .document
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or_default();
        Ok(NoteRevision {
            tenant: self.owner,
            file_id: self
                .source_id
                .parse()
                .map_err(|_| FamilyPipelineError::Source)?,
            // Only the title was stored, and it is all that the analysis takes from the path.
            path: format!("{title}.md"),
            blob: self.blob.clone(),
            text: self.text_of("note")?.ok_or(FamilyPipelineError::Source)?,
        })
    }

    /// The text of the block `block_id`, when the document has it.
    fn text_of(&self, block_id: &str) -> Result<Option<String>, FamilyPipelineError> {
        let document: AnalyzedDocument = serde_json::from_value(self.document.clone())?;
        Ok(document
            .blocks
            .iter()
            .find(|block| block.block_id == block_id)
            .and_then(|block| block.text_value())
            .map(str::to_owned))
    }
}
