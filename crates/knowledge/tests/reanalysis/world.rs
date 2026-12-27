//! One library with an item of each family, and the worker that repeats its analyses.

use std::future::{Future, ready};
use std::pin::Pin;
use std::time::Duration;

use ratatoskr_ai_archive_contracts::{AiArchiveProvenance, AiProject};
use ratatoskr_document_contracts::ContentDocumentExtracted;
use ratatoskr_event_envelope::{EventEnvelope, EventPayload as _};
use ratatoskr_github_contracts::RepositoryAnalysisRequested;
use ratatoskr_identifiers::{BlobRef, OperationId, TenantRef};
use ratatoskr_knowledge::test_support::archive::conversation_from_json;
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    BlobStore, DocumentIntake, DocumentIntakeError, DocumentIntakeOutcome, EventCause,
    FamilyPipeline, LibraryFamily, NoteRevision, ProviderResponse, ProviderUsage, Reanalyses,
    ReanalysisError, ReanalysisWorker, RepositoryReadmeError, RepositoryReadmeResolver,
    ScriptedProvider, SourceInbox,
};
use ratatoskr_social_contracts::{SocialSourceCaptured, SocialSourceSnapshot};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

pub(crate) const OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
pub(crate) const STRANGER: &str = "user:018f0000-0000-7000-8000-000000000099";
pub(crate) const DOCUMENT: &str = "018f0000-0000-7000-8000-000000000a01";
pub(crate) const POST: &str = "018f0000-0000-7000-8000-000000000201";
pub(crate) const REPOSITORY: &str = "018f0000-0000-7000-8000-000000000701";
pub(crate) const CONVERSATION: &str = "018f0000-0000-7000-8000-000000000403";
pub(crate) const PROJECT: &str = "018f0000-0000-7000-8000-000000000404";
pub(crate) const NOTE: &str = "018f0000-0000-7000-8000-000000000801";
const BLOCK: &str = "018f0000-0000-7000-8000-000000000b01";
const README: &str = "# Project\nA quokka library.";

/// A valid answer for the article of [`World::article`].
pub(crate) fn article_answer(summary: &str) -> Value {
    json!({"summary": summary,
           "key_points": [{"text": "They were seen.", "source_block_indexes": [0]}]})
}

/// A valid answer for the post of [`World::send_post`].
pub(crate) fn post_answer(summary: &str) -> Value {
    json!({"summary": summary, "topics": [], "evidence_excerpt": "quokka", "confidence": "grounded"})
}

/// A valid answer for the source that [`World::deliver`] delivers.
pub(crate) fn answer_of(family: LibraryFamily, summary: &str) -> Value {
    let excerpt = |excerpt: &str| json!({"summary": summary, "topics": ["animals"], "evidence_excerpt": excerpt});
    match family {
        LibraryFamily::Article => article_answer(summary),
        LibraryFamily::Social => post_answer(summary),
        LibraryFamily::AiArchiveConversation => {
            json!({"summary": summary, "summary_message_ids": ["m-1"], "decisions": []})
        }
        LibraryFamily::AiArchiveProject => excerpt("about quokkas"),
        LibraryFamily::Note => excerpt("quokka note"),
        LibraryFamily::Repository => json!({
            "summary": summary, "topics": ["animals"], "evidence_excerpt": "quokka library",
            "readme_evidence": "present"
        }),
    }
}

fn response(value: &Value) -> ProviderResponse {
    ProviderResponse {
        bytes: value.to_string().into_bytes(),
        request_id: None,
        usage: ProviderUsage {
            input_tokens: 10,
            output_tokens: 5,
        },
    }
}

pub(crate) fn answers(values: &[Value]) -> ScriptedProvider {
    ScriptedProvider::new(values.iter().map(|value| Ok(response(value))))
}

pub(crate) fn operation(number: u128) -> Uuid {
    Uuid::from_u128(0x018f_0000_0000_7000_8000_0000_000f_0000 + number)
}

fn digest(digit: char) -> Value {
    json!({"algorithm": "sha256", "hex": digit.to_string().repeat(64)})
}

fn event(kind: &str, producer: &str, payload: &Value) -> TestResult<EventEnvelope> {
    Ok(serde_json::from_value(json!({
        "event_id": Uuid::now_v7(), "event_type": kind, "occurred_at": "2026-08-17T10:00:00Z",
        "producer": producer, "aggregate_id": format!("document:{DOCUMENT}"),
        "correlation_id": format!("operation:{}", operation(0)),
        "causation_id": "command:018f0000-0000-7000-8000-000000000a04",
        "tenant_id": OWNER, "schema_version": 1, "payload": payload
    }))?)
}

struct Readme;

impl RepositoryReadmeResolver for Readme {
    fn read_readme<'a>(
        &'a self,
        _reference: &'a BlobRef,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, RepositoryReadmeError>> + Send + 'a>> {
        Box::pin(ready(Ok(README.as_bytes().to_vec())))
    }
}

pub(crate) struct World {
    pub(crate) database: TestDatabase,
    root: TemporaryBlobRoot,
}

impl World {
    pub(crate) async fn create() -> TestResult<Self> {
        Ok(Self {
            database: TestDatabase::create().await?,
            root: TemporaryBlobRoot::create().await?,
        })
    }

    pub(crate) fn blobs(&self) -> BlobStore {
        BlobStore::new(self.root.path(), 65_536)
    }

    pub(crate) fn pool(&self) -> &sqlx::PgPool {
        self.database.database.pool()
    }

    /// Delivers the article, for `sent` when the user waits for it.
    pub(crate) async fn article(
        &self,
        provider: &ScriptedProvider,
        sent: Option<Uuid>,
    ) -> Result<DocumentIntakeOutcome, DocumentIntakeError> {
        let payload = json!({
            "document": {
                "document_id": DOCUMENT, "source_address": "https://example.com/quokka",
                "content_digest": digest('a'), "title": "Quokka notes", "language": "en",
                "blocks": [{"kind": "paragraph", "block_id": BLOCK,
                            "text": "Quokkas were seen in March."}],
                "provenance": []
            },
            "document_blob": {
                "owner_service": "ratatoskr-extractor", "digest": digest('a'),
                "media_type": "application/json", "length_bytes": 256
            },
            "operation_id": sent
        });
        let kind = ContentDocumentExtracted::EVENT_TYPE;
        let fact = event(kind, "ratatoskr-extractor", &payload)
            .map_err(|_| DocumentIntakeError::InvalidPayload)?;
        DocumentIntake::new(&self.database.database, 4_000, Duration::from_secs(5))
            .accept(&fact, provider, &self.blobs())
            .await
    }

    /// Delivers the post, for `sent` when the user waits for it. It says whether it was analysed.
    pub(crate) async fn post(
        &self,
        provider: &ScriptedProvider,
        sent: Option<Uuid>,
    ) -> TestResult<bool> {
        let source: SocialSourceSnapshot = serde_json::from_value(json!({
            "social_source_id": POST, "platform": "instagram", "external_post_id": "C0deShort",
            "owner": OWNER, "captured_at": "2026-08-17T10:00:00Z", "text": "a quokka",
            "content_digest": digest('b'), "acquisition": "browser_extension",
            "saved_authority": "explicit_user_capture", "completeness": "complete",
            "upstream_availability": "available"
        }))?;
        let payload = json!({"source": source, "operation_id": sent});
        let kind = SocialSourceCaptured::EVENT_TYPE;
        let fact = event(kind, "ratatoskr-instagram", &payload)?;
        let blobs = self.blobs();
        let analysed = self
            .pipeline(provider, &blobs)
            .accept_social(&fact, &source, sent.map(OperationId))
            .await?;
        Ok(analysed.is_some())
    }

    /// Delivers the source of `family` as a new fact of the same revision.
    pub(crate) async fn deliver(
        &self,
        family: LibraryFamily,
        provider: &ScriptedProvider,
    ) -> TestResult {
        match family {
            LibraryFamily::Article => {
                self.article(provider, None).await?;
            }
            LibraryFamily::Social => {
                self.post(provider, None).await?;
            }
            LibraryFamily::AiArchiveConversation => self.conversation(provider).await?,
            LibraryFamily::AiArchiveProject => self.project(provider).await?,
            LibraryFamily::Note => self.note(provider).await?,
            LibraryFamily::Repository => self.repository(provider).await?,
        }
        Ok(())
    }

    fn pipeline<'a>(
        &'a self,
        provider: &'a ScriptedProvider,
        blobs: &'a BlobStore,
    ) -> FamilyPipeline<'a, ScriptedProvider> {
        FamilyPipeline::new(
            &self.database.database,
            provider,
            blobs,
            Duration::from_secs(5),
        )
    }

    pub(crate) async fn conversation(&self, provider: &ScriptedProvider) -> TestResult {
        let conversation = conversation_from_json(
            &json!({
                "ai_conversation_id": CONVERSATION, "provider": "chatgpt", "owner": OWNER,
                "title": "Quokkas", "messages": [{
                    "external_message_id": "m-1", "author_role": "user",
                    "parts": [{"part_kind": "text", "text": "Where do quokkas live?"}],
                    "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
                }],
                "content_digest": digest('0'),
                "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
            })
            .to_string(),
        )?;
        let blobs = self.blobs();
        self.pipeline(provider, &blobs)
            .execute_archive(&conversation)
            .await?;
        Ok(())
    }

    pub(crate) async fn project(&self, provider: &ScriptedProvider) -> TestResult {
        let project: AiProject = serde_json::from_value(json!({
            "ai_project_id": PROJECT, "provider": "chatgpt", "title": "Quokkas",
            "instructions": "Learn about quokkas.",
            "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
        }))?;
        let provenance: AiArchiveProvenance = serde_json::from_value(json!({
            "ai_archive_id": "018f0000-0000-7000-8000-0000000004a1", "provider": "chatgpt",
            "owner": OWNER,
            "source_export": {
                "owner_service": "ratatoskr-chatgpt", "digest": digest('0'),
                "media_type": "application/json", "length_bytes": 512
            },
            "imported_at": "2026-08-17T10:00:00Z",
            "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
        }))?;
        let inbox = SourceInbox::new(&self.database.database);
        let id = Uuid::now_v7();
        let kind = "ai_archive.project.updated.v1";
        let digest = serde_json::from_value(digest('d'))?;
        inbox
            .accept_ai_project(id, kind, &provenance, &project, &digest)
            .await?;
        let blobs = self.blobs();
        self.pipeline(provider, &blobs)
            .execute_archive_project_event(&inbox, id)
            .await?;
        Ok(())
    }

    pub(crate) async fn note(&self, provider: &ScriptedProvider) -> TestResult {
        let text = "A quokka note.";
        let note = NoteRevision {
            tenant: OWNER.parse::<TenantRef>()?,
            file_id: NOTE.parse()?,
            path: "animals/Quokka.md".to_owned(),
            blob: serde_json::from_value(json!({
                "owner_service": "ratatoskr-notes", "digest": digest('e'),
                "media_type": "text/markdown", "length_bytes": text.len()
            }))?,
            text: text.to_owned(),
        };
        let blobs = self.blobs();
        self.pipeline(provider, &blobs).execute_note(&note).await?;
        Ok(())
    }

    pub(crate) async fn repository(&self, provider: &ScriptedProvider) -> TestResult {
        // Every request of the Catalog has its own identity, also for the same revision.
        let request_id = Uuid::now_v7();
        let readme = json!({
            "owner_service": "ratatoskr-github",
            "digest": {"algorithm": "sha256", "hex": hex::encode(Sha256::digest(README))},
            "media_type": "text/markdown", "length_bytes": README.len()
        });
        let request: RepositoryAnalysisRequested = serde_json::from_value(json!({
            "owner": OWNER, "repository_id": REPOSITORY, "github_repository_numeric_id": 42,
            "request_id": request_id,
            "source_revision": {
                "attributes_digest": digest('a'),
                "readme": {"state": "present", "content_ref": readme}
            },
            "repository_attributes": {
                "repository_full_name": "owner/project", "description": "Quokkas.",
                "primary_language": null
            },
            "requested_contract": "repository_analysis", "idempotency_key": {
                "algorithm": "sha256", "hex": hex::encode(Sha256::digest(request_id.as_bytes()))
            }
        }))?;
        let cause = EventCause {
            event_id: Uuid::now_v7(),
            correlation_id: format!("operation:{}", operation(0)).parse()?,
        };
        let blobs = self.blobs();
        self.pipeline(provider, &blobs)
            .execute_repository(&request, &cause, &Readme)
            .await?;
        Ok(())
    }

    /// Asks for a repeat and returns the operation that runs it.
    pub(crate) async fn ask(
        &self,
        tenant: &str,
        analysis: Uuid,
        operation: Uuid,
    ) -> Result<Uuid, ReanalysisError> {
        Reanalyses::new(&self.database.database)
            .request(tenant, analysis, operation)
            .await
    }

    /// Lets the worker look for one repeat that is due.
    pub(crate) async fn step(&self, provider: &ScriptedProvider) -> TestResult<bool> {
        let blobs = self.blobs();
        let worker = ReanalysisWorker::new(
            &self.database.database,
            provider,
            &blobs,
            4_000,
            Duration::from_secs(5),
        );
        Ok(worker.step().await?)
    }

    /// The analysis that search shows.
    pub(crate) async fn shown(&self) -> TestResult<Uuid> {
        Ok(
            sqlx::query_scalar("select latest_output_id from knowledge.search_documents")
                .fetch_one(self.pool())
                .await?,
        )
    }

    /// The title and the text that search shows.
    pub(crate) async fn entry(&self) -> TestResult<(String, String, String)> {
        Ok(
            sqlx::query_as("select title, lead, body from knowledge.search_documents")
                .fetch_one(self.pool())
                .await?,
        )
    }

    pub(crate) async fn count(&self, sql: &'static str) -> TestResult<i64> {
        Ok(sqlx::query_scalar(sql).fetch_one(self.pool()).await?)
    }

    /// The report of `operation`, when there is one.
    pub(crate) async fn report(&self, operation: Uuid) -> TestResult<Option<Value>> {
        let reports: Vec<Value> = sqlx::query_scalar(
            "select payload -> 'payload' from knowledge.outbox
             where subject = 'evt.platform.operation.reported.v1'
               and payload -> 'payload' ->> 'operation_id' = $1",
        )
        .bind(operation.to_string())
        .fetch_all(self.pool())
        .await?;
        assert!(reports.len() <= 1, "one operation ends once");
        Ok(reports.into_iter().next())
    }

    /// The status of the report and the code of its error.
    pub(crate) async fn end(&self, operation: Uuid) -> TestResult<(String, Option<String>)> {
        let report = self.report(operation).await?.ok_or("no report")?;
        let text = |path: &str| {
            report
                .pointer(path)
                .and_then(Value::as_str)
                .map(str::to_owned)
        };
        Ok((text("/status").ok_or("no status")?, text("/error/code")))
    }

    pub(crate) async fn cleanup(self) -> TestResult {
        self.database.cleanup().await?;
        Ok(())
    }
}
