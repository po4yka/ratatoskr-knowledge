//! U+0000 in a source text or in an answer: `PostgreSQL` cannot store it in `text` or `jsonb`, so it
//! must never reach the database, and above all not after a paid provider call.

use std::future::{Future, ready};
use std::pin::Pin;
use std::time::Duration;

use ratatoskr_event_envelope::EventEnvelope;
use ratatoskr_github_contracts::RepositoryAnalysisRequested;
use ratatoskr_identifiers::{BlobRef, EntityRef, TenantRef};
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    BlobStore, DocumentIntake, DocumentIntakeOutcome, EventCause, FamilyPipeline,
    FamilyPipelineError, NoteRevision, ProviderResponse, ProviderUsage, RepositoryReadmeError,
    RepositoryReadmeResolver, ScriptedProvider,
};
use ratatoskr_social_contracts::SocialSourceSnapshot;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
const SOURCE: &str = "018f0000-0000-7000-8000-000000000201";
const EVENT: &str = "018f0000-0000-7000-8000-000000000801";
const DIRTY: &str = "The quokka\u{0}crossed the island.";
const CLEAN: &str = "The quokka crossed the island.";
const TIMEOUT: Duration = Duration::from_secs(5);

fn digest(bytes: &[u8]) -> Value {
    json!({"algorithm": "sha256", "hex": hex::encode(Sha256::digest(bytes))})
}

fn answer(value: &Value) -> ProviderResponse {
    ProviderResponse {
        bytes: value.to_string().into_bytes(),
        request_id: None,
        usage: ProviderUsage {
            input_tokens: 5,
            output_tokens: 5,
        },
    }
}

fn excerpt_answer(excerpt: &str) -> Value {
    json!({"summary": "A quokka crossed.", "topics": [], "evidence_excerpt": excerpt})
}

fn social_answer(summary: &str) -> Value {
    json!({"summary": summary, "topics": [], "evidence_excerpt": CLEAN, "confidence": "grounded"})
}

fn social(text: &str) -> Result<SocialSourceSnapshot, serde_json::Error> {
    serde_json::from_value(json!({
        "social_source_id": SOURCE, "platform": "x", "external_post_id": "1234567890",
        "owner": OWNER, "captured_at": "2026-08-17T10:00:00Z", "text": text,
        "content_digest": digest(b"post"), "acquisition": "official_api",
        "saved_authority": "authoritative_platform_state", "completeness": "complete",
        "upstream_availability": "available"
    }))
}

/// One database, one blob root and one scripted provider.
struct Bench {
    database: TestDatabase,
    root: TemporaryBlobRoot,
    provider: ScriptedProvider,
}

impl Bench {
    async fn new(answers: &[Value]) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self {
            database: TestDatabase::create().await?,
            root: TemporaryBlobRoot::create().await?,
            provider: ScriptedProvider::new(answers.iter().map(|value| Ok(answer(value)))),
        })
    }

    fn blobs(&self) -> BlobStore {
        BlobStore::new(self.root.path(), 65_536)
    }

    /// The provider was paid once, and it, search and the stored document have the clean text.
    async fn assert_clean(self) -> TestResult {
        let requests = self.provider.requests()?;
        assert_eq!(requests.len(), 1, "one paid call");
        for request in &requests {
            assert!(
                request.source_content.contains(CLEAN),
                "{}",
                request.source_content
            );
        }
        let (text, document): (String, Value) = sqlx::query_as(
            "select s.lead || ' ' || s.body, o.document from knowledge.search_documents s
             join knowledge.analysis_outputs o on o.output_id = s.latest_output_id",
        )
        .fetch_one(self.database.database.pool())
        .await?;
        assert!(text.contains(CLEAN), "{text}");
        assert!(document.to_string().contains(CLEAN), "{document}");
        self.database.cleanup().await?;
        Ok(())
    }
}

#[tokio::test]
async fn an_article_with_nul_is_analysed_with_one_call() -> TestResult {
    let bench = Bench::new(&[json!({
        "summary": "A quokka crossed.",
        "key_points": [{"text": "It crossed.", "source_block_indexes": [0]}]
    })])
    .await?;
    let envelope: EventEnvelope = serde_json::from_value(json!({
        "event_id": EVENT, "event_type": "content.document.extracted.v1",
        "occurred_at": "2026-08-27T06:00:00Z", "producer": "ratatoskr-extractor",
        "tenant_id": OWNER, "aggregate_id": format!("document:{SOURCE}"),
        "correlation_id": format!("operation:{SOURCE}"),
        "causation_id": format!("command:{SOURCE}"), "schema_version": 1,
        "payload": {
            "document": {
                "document_id": SOURCE, "source_address": "document:quokka",
                "content_digest": digest(b"pdf"), "title": "Quokka\u{0}notes",
                "blocks": [{"kind": "paragraph", "block_id": EVENT, "text": DIRTY}],
                "provenance": []
            },
            "document_blob": {"owner_service": "ratatoskr-extractor", "digest": digest(b"pdf"),
                "media_type": "application/json", "length_bytes": 256}
        }
    }))?;

    let outcome = DocumentIntake::new(&bench.database.database, 4_000, TIMEOUT)
        .accept(&envelope, &bench.provider, &bench.blobs())
        .await?;

    assert_eq!(outcome, DocumentIntakeOutcome::Analysed);
    let title: String = sqlx::query_scalar("select title from knowledge.search_documents")
        .fetch_one(bench.database.database.pool())
        .await?;
    assert_eq!(title, "Quokka notes");
    bench.assert_clean().await
}

#[tokio::test]
async fn a_note_with_nul_is_analysed_with_one_call() -> TestResult {
    let bench = Bench::new(&[excerpt_answer(CLEAN)]).await?;
    let note = NoteRevision {
        tenant: TenantRef::parse(OWNER)?,
        file_id: uuid::Uuid::parse_str(SOURCE)?,
        path: "Quokka.md".to_owned(),
        blob: serde_json::from_value(json!({
            "owner_service": "ratatoskr-notes", "digest": digest(DIRTY.as_bytes()),
            "media_type": "text/markdown", "length_bytes": DIRTY.len()
        }))?,
        text: DIRTY.to_owned(),
    };
    let blobs = bench.blobs();
    FamilyPipeline::new(&bench.database.database, &bench.provider, &blobs, TIMEOUT)
        .execute_note(&note)
        .await?;
    bench.assert_clean().await
}

struct Readme;

impl RepositoryReadmeResolver for Readme {
    fn read_readme<'a>(
        &'a self,
        _reference: &'a BlobRef,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, RepositoryReadmeError>> + Send + 'a>> {
        Box::pin(ready(Ok(DIRTY.as_bytes().to_vec())))
    }
}

#[tokio::test]
async fn a_repository_with_nul_is_analysed_with_one_call() -> TestResult {
    let mut value = excerpt_answer(CLEAN);
    value["readme_evidence"] = "present".into();
    let bench = Bench::new(&[value]).await?;
    let request: RepositoryAnalysisRequested = serde_json::from_value(json!({
        "owner": OWNER, "repository_id": SOURCE, "github_repository_numeric_id": 42,
        "request_id": EVENT,
        "source_revision": {
            "attributes_digest": digest(b"attributes"),
            "readme": {"state": "present", "content_ref": {
                "owner_service": "ratatoskr-github", "digest": digest(DIRTY.as_bytes()),
                "media_type": "text/markdown", "length_bytes": DIRTY.len()}}
        },
        "repository_attributes": {"repository_full_name": "owner/quokka",
            "description": "Quokka tools"},
        "requested_contract": "repository_analysis", "idempotency_key": digest(b"key")
    }))?;
    let cause = EventCause {
        event_id: uuid::Uuid::parse_str(EVENT)?,
        correlation_id: EntityRef::parse(&format!("operation:{SOURCE}"))?,
    };
    let blobs = bench.blobs();
    FamilyPipeline::new(&bench.database.database, &bench.provider, &blobs, TIMEOUT)
        .execute_repository(&request, &cause, &Readme)
        .await?;
    bench.assert_clean().await
}

/// Runs one clean post against `answers` and returns the summary or the failure.
async fn post_answered(
    answers: &[Value],
) -> Result<(Result<String, FamilyPipelineError>, usize), Box<dyn std::error::Error>> {
    let bench = Bench::new(answers).await?;
    let blobs = bench.blobs();
    let outcome = FamilyPipeline::new(&bench.database.database, &bench.provider, &blobs, TIMEOUT)
        .execute_social(&social(CLEAN)?)
        .await
        .map(|analysis| analysis.summary);
    let calls = bench.provider.call_count()?;
    bench.database.cleanup().await?;
    Ok((outcome, calls))
}

#[tokio::test]
async fn an_answer_with_nul_is_invalid_and_repaired_once() -> TestResult {
    let dirty = social_answer("A quokka\u{0}crossed.");

    let (repaired, calls) =
        post_answered(&[dirty.clone(), social_answer("A quokka crossed.")]).await?;
    assert_eq!(repaired?, "A quokka crossed.");
    assert_eq!(calls, 2);

    let (refused, calls) = post_answered(&[dirty.clone(), dirty]).await?;
    assert!(
        matches!(refused, Err(FamilyPipelineError::Invalid)),
        "{refused:?}"
    );
    assert_eq!(calls, 2);
    Ok(())
}
