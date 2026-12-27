//! The internal routes that return one accepted analysis and the exact document it was made from.

use std::future::{Future, ready};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt as _;
use ratatoskr_document_contracts::{ContentDocumentExtracted, Document, DocumentBlock};
use ratatoskr_event_envelope::{EventEnvelope, EventPayload as _};
use ratatoskr_github_contracts::RepositoryAnalysisRequested;
use ratatoskr_identifiers::{BlobRef, BlockId, Extensions};
use ratatoskr_knowledge::test_support::archive::conversation_from_json;
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    BlobStore, DocumentIntake, EventCause, FamilyPipeline, NoteRevision, ProviderResponse,
    ProviderUsage, RepositoryReadmeError, RepositoryReadmeResolver, ScriptedProvider, SourceInbox,
};
use ratatoskr_knowledge_service::{Metrics, api_router};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tower::ServiceExt as _;
use uuid::Uuid;

#[path = "analysis_read/by_source.rs"]
mod by_source;
#[path = "analysis_read/library.rs"]
mod library;
#[path = "analysis_read/post_text.rs"]
mod post_text;
#[path = "analysis_read/reanalysis.rs"]
mod reanalysis;
#[path = "analysis_read/removal.rs"]
mod removal;
#[path = "analysis_read/structured.rs"]
mod structured;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
const STRANGER: &str = "user:018f0000-0000-7000-8000-000000000099";
const PAGE_BYTES: usize = 262_144;

struct Fixture {
    database: TestDatabase,
    root: TemporaryBlobRoot,
}

impl Fixture {
    async fn create() -> TestResult<Self> {
        Ok(Self {
            database: TestDatabase::create().await?,
            root: TemporaryBlobRoot::create().await?,
        })
    }

    fn blobs(&self) -> BlobStore {
        BlobStore::new(self.root.path(), 16_777_216)
    }

    async fn get(&self, path: &str) -> TestResult<(StatusCode, Value)> {
        let app = api_router(
            self.database.database.clone(),
            Arc::new(Metrics::new()),
            None,
            None,
        );
        let response = app
            .oneshot(Request::builder().uri(path).body(Body::empty())?)
            .await?;
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL),
            Some(&header::HeaderValue::from_static("no-store"))
        );
        let status = response.status();
        let body = response.into_body().collect().await?.to_bytes();
        assert!(body.len() <= PAGE_BYTES, "{} bytes", body.len());
        Ok((status, serde_json::from_slice(&body).unwrap_or(Value::Null)))
    }

    async fn analysis(&self, id: Uuid) -> TestResult<Value> {
        let (status, body) = self
            .get(&format!("/internal/analyses/{id}?tenant={OWNER}"))
            .await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        Ok(body)
    }

    async fn document(&self, id: Uuid) -> TestResult<Value> {
        let (status, body) = self
            .get(&format!("/internal/analyses/{id}/document?tenant={OWNER}"))
            .await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        Ok(body)
    }

    /// The source leads to its analysis `id`, with the time that the analysis has.
    async fn assert_found_by_source(
        &self,
        id: Uuid,
        family: &str,
        source_id: &str,
        title: &str,
    ) -> TestResult {
        let path = format!(
            "/internal/analyses/by-source?tenant={OWNER}&family={family}&source_id={source_id}"
        );
        let (status, body) = self.get(&path).await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        let analysis = self.analysis(id).await?;
        let analyzed_at = analysis.get("analyzed_at");
        assert_eq!(
            body,
            json!({"analysis_id": id, "title": title, "analyzed_at": analyzed_at})
        );
        Ok(())
    }

    /// The only accepted output, by the identity that search returns.
    async fn output(&self) -> TestResult<Uuid> {
        Ok(
            sqlx::query_scalar("select output_id from knowledge.analysis_outputs")
                .fetch_one(self.database.database.pool())
                .await?,
        )
    }
}

fn answer(value: &Value) -> ScriptedProvider {
    ScriptedProvider::new([Ok(ProviderResponse {
        bytes: value.to_string().into_bytes(),
        request_id: None,
        usage: ProviderUsage {
            input_tokens: 10,
            output_tokens: 5,
        },
    })])
}

fn digest(digit: char) -> Value {
    json!({"algorithm": "sha256", "hex": digit.to_string().repeat(64)})
}

fn article(blocks: &[DocumentBlock], revision: char) -> TestResult<EventEnvelope> {
    let document: Document = serde_json::from_value(json!({
        "document_id": "018f0000-0000-7000-8000-000000000a01",
        "source_address": "https://example.com/quokka?page=1",
        "content_digest": digest(revision),
        "title": "Quokka notes", "language": "en",
        "blocks": blocks, "provenance": []
    }))?;
    let document_blob: BlobRef = serde_json::from_value(json!({
        "owner_service": "ratatoskr-extractor", "digest": digest('a'),
        "media_type": "application/json", "length_bytes": 256
    }))?;
    Ok(serde_json::from_value(json!({
        "event_id": "018f0000-0000-7000-8000-000000000a02",
        "event_type": ContentDocumentExtracted::EVENT_TYPE,
        "occurred_at": "2026-08-27T06:00:00Z",
        "producer": "ratatoskr-extractor",
        "aggregate_id": "document:018f0000-0000-7000-8000-000000000a01",
        "correlation_id": "operation:018f0000-0000-7000-8000-000000000a03",
        "causation_id": "command:018f0000-0000-7000-8000-000000000a04",
        "tenant_id": OWNER,
        "schema_version": 1,
        "payload": ContentDocumentExtracted {
            document, document_blob, operation_id: None, extensions: Extensions::new(),
        }
    }))?)
}

fn paragraph(text: impl Into<String>) -> DocumentBlock {
    DocumentBlock::Paragraph {
        block_id: BlockId::new_v7(),
        text: text.into(),
    }
}

async fn accept_article(
    fixture: &Fixture,
    blocks: Vec<DocumentBlock>,
    context_characters: usize,
) -> TestResult<Uuid> {
    DocumentIntake::new(
        &fixture.database.database,
        context_characters,
        Duration::from_secs(5),
    )
    .accept(
        &article(&blocks, 'a')?,
        &answer(&json!({
            "summary": "Quokkas crossed the island.",
            "key_points": [
                {"text": "They were seen in March.", "source_block_indexes": [1, 0]},
                {"text": "A heading says so.", "source_block_indexes": [0]}
            ]
        })),
        &fixture.blobs(),
    )
    .await?;
    fixture.output().await
}

#[tokio::test]
async fn an_article_is_read_with_citations_that_name_its_blocks() -> TestResult {
    let fixture = Fixture::create().await?;
    let blocks = vec![
        DocumentBlock::Heading {
            block_id: BlockId::new_v7(),
            level: 2,
            text: "Migration".to_owned(),
        },
        paragraph("Quokkas were seen in March."),
        paragraph("x".repeat(400)),
    ];
    let wire = serde_json::to_value(&blocks)?;
    let id = accept_article(&fixture, blocks, 200).await?;

    let analysis = fixture.analysis(id).await?;
    let (first, second) = (&wire[0]["block_id"], &wire[1]["block_id"]);
    assert_eq!(analysis["analysis_id"], json!(id));
    assert_eq!(analysis["family"], "article");
    assert_eq!(analysis["contract_version"], "article_v1");
    assert_eq!(analysis["prompt_version"], "article_prompt_v1");
    assert_eq!(analysis["context_builder_version"], "document_context_v1");
    assert_eq!(analysis["provider"], "scripted_fake");
    assert_eq!(analysis["model"], "fake_default_v1");
    assert_eq!(analysis["owner_context"], "ratatoskr-extractor");
    assert_eq!(
        analysis["document_id"],
        "018f0000-0000-7000-8000-000000000a01"
    );
    assert_eq!(analysis["title"], "Quokka notes");
    assert_eq!(analysis["source_url"], "https://example.com/quokka?page=1");
    assert_eq!(analysis["result"]["summary"], "Quokkas crossed the island.");
    assert_eq!(
        analysis["citations"],
        json!([
            {"path": "/key_points/0", "block_id": second},
            {"path": "/key_points/0", "block_id": first},
            {"path": "/key_points/1", "block_id": first}
        ])
    );
    let at = analysis["analyzed_at"].as_str().ok_or("no time")?;
    assert!(at.ends_with('Z') && at.contains('T'), "{at}");

    // The third block did not fit into the context: it is still served, and marked.
    let document = fixture.document(id).await?;
    assert_eq!(
        document,
        json!({
            "analysis_id": id,
            "document_id": "018f0000-0000-7000-8000-000000000a01",
            "title": "Quokka notes",
            "language": "en",
            "blocks": [
                {"block_id": first, "kind": "heading", "level": 2, "text": "Migration",
                 "in_context": true, "continues": false},
                {"block_id": second, "kind": "paragraph", "text": "Quokkas were seen in March.",
                 "in_context": true, "continues": false},
                {"block_id": wire[2]["block_id"], "kind": "paragraph", "text": "x".repeat(400),
                 "in_context": false, "continues": false}
            ],
            "next_offset": null
        })
    );
    fixture.database.cleanup().await?;
    Ok(())
}

/// A later extraction of the same document has its own analysis, and the first keeps its own text.
#[tokio::test]
async fn an_analysis_keeps_the_text_it_was_made_from() -> TestResult {
    let fixture = Fixture::create().await?;
    let id = accept_article(
        &fixture,
        vec![paragraph("Old one."), paragraph("Old two.")],
        4_000,
    )
    .await?;
    let provider = answer(&json!({
        "summary": "New.", "key_points": [{"text": "New.", "source_block_indexes": [0]}]
    }));
    DocumentIntake::new(&fixture.database.database, 4_000, Duration::from_secs(5))
        .accept(
            &article(&[paragraph("New.")], 'b')?,
            &provider,
            &fixture.blobs(),
        )
        .await?;
    let later: Uuid = sqlx::query_scalar(
        "select output_id from knowledge.analysis_outputs where output_id <> $1",
    )
    .bind(id)
    .fetch_one(fixture.database.database.pool())
    .await?;
    let (old, new) = (fixture.document(id).await?, fixture.document(later).await?);
    assert_eq!(old["document_id"], new["document_id"]);
    assert_eq!(old["blocks"][0]["text"], "Old one.");
    assert_eq!(new["blocks"][0]["text"], "New.");
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn an_unknown_and_a_foreign_analysis_get_the_same_answer() -> TestResult {
    let fixture = Fixture::create().await?;
    let id = accept_article(&fixture, vec![paragraph("One."), paragraph("Two.")], 4_000).await?;
    let unknown = Uuid::now_v7();
    for suffix in ["", "/document"] {
        let missing = fixture
            .get(&format!(
                "/internal/analyses/{unknown}{suffix}?tenant={OWNER}"
            ))
            .await?;
        let foreign = fixture
            .get(&format!(
                "/internal/analyses/{id}{suffix}?tenant={STRANGER}"
            ))
            .await?;
        assert_eq!(missing.0, StatusCode::NOT_FOUND);
        assert_eq!(missing.1, json!({"error": "analysis_not_found"}));
        assert_eq!(missing, foreign);

        for (path, code) in [
            (format!("/internal/analyses/{id}{suffix}"), "missing_tenant"),
            (
                format!("/internal/analyses/{id}{suffix}?tenant={OWNER}&x=1"),
                "invalid_parameters",
            ),
            (
                format!("/internal/analyses/nope{suffix}?tenant={OWNER}"),
                "invalid_analysis_id",
            ),
        ] {
            let refused = fixture.get(&path).await?;
            assert_eq!(refused.0, StatusCode::BAD_REQUEST, "{path}");
            assert_eq!(refused.1, json!({"error": code}), "{path}");
        }
    }
    let negative = fixture
        .get(&format!(
            "/internal/analyses/{id}/document?tenant={OWNER}&offset=-1"
        ))
        .await?;
    assert_eq!(negative.1, json!({"error": "invalid_parameters"}));
    fixture.database.cleanup().await?;
    Ok(())
}

/// Every page is bounded, and the pages together are the whole text, also when one block alone is
/// larger than a page.
#[tokio::test]
async fn a_document_larger_than_a_page_is_read_in_bounded_pages() -> TestResult {
    let fixture = Fixture::create().await?;
    let long: String = "Длинный текст \u{1}\n".repeat(120_000);
    let id = accept_article(
        &fixture,
        vec![
            paragraph("One."),
            paragraph("Two."),
            paragraph(long.clone()),
        ],
        4_000,
    )
    .await?;
    let mut offset = Some(0);
    let mut pages = 0;
    let mut text = String::new();
    let mut last_continues = true;
    while let Some(from) = offset {
        let (status, page) = fixture
            .get(&format!(
                "/internal/analyses/{id}/document?tenant={OWNER}&offset={from}"
            ))
            .await?;
        assert_eq!(status, StatusCode::OK);
        for block in page["blocks"].as_array().ok_or("no blocks")? {
            text.push_str(block["text"].as_str().ok_or("no text")?);
            last_continues = block["continues"].as_bool().ok_or("no marker")?;
        }
        offset = page["next_offset"].as_u64();
        pages += 1;
        assert!(pages < 50);
    }
    assert!(pages > 1);
    assert!(!last_continues);
    assert_eq!(text, format!("One.Two.{long}"));
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_stored_result_that_breaks_its_contract_is_never_served() -> TestResult {
    let fixture = Fixture::create().await?;
    let id = accept_article(&fixture, vec![paragraph("One."), paragraph("Two.")], 4_000).await?;
    sqlx::query("update knowledge.analysis_outputs set result = '{\"summary\":\"x\"}'")
        .execute(fixture.database.database.pool())
        .await?;
    let (status, body) = fixture
        .get(&format!("/internal/analyses/{id}?tenant={OWNER}"))
        .await?;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body, json!({"error": "analysis_integrity"}));
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_social_post_is_read_as_one_block() -> TestResult {
    let fixture = Fixture::create().await?;
    let provider = answer(&json!({
        "summary": "Useful post.", "topics": ["rust"],
        "evidence_excerpt": "useful post", "confidence": "grounded"
    }));
    FamilyPipeline::new(
        &fixture.database.database,
        &provider,
        &fixture.blobs(),
        Duration::from_secs(1),
    )
    .execute_social(&serde_json::from_value(json!({
        "social_source_id": "018f0000-0000-7000-8000-000000000201",
        "platform": "x", "external_post_id": "1234567890123456789", "owner": OWNER,
        "captured_at": "2026-08-17T10:00:00Z", "text": "A useful post.",
        "content_digest": digest('b'), "acquisition": "official_api",
        "saved_authority": "authoritative_platform_state",
        "completeness": "complete", "upstream_availability": "available"
    }))?)
    .await?;
    let id = fixture.output().await?;
    let analysis = fixture.analysis(id).await?;
    assert_eq!(analysis["family"], "social");
    fixture
        .assert_found_by_source(
            id,
            "social",
            "018f0000-0000-7000-8000-000000000201",
            "x post",
        )
        .await?;
    assert_eq!(
        analysis["citations"],
        json!([{"path": "/evidence_excerpt", "block_id": "post"}])
    );
    assert_eq!(
        fixture.document(id).await?["blocks"],
        json!([{"block_id": "post", "kind": "paragraph", "text": "A useful post.",
                "in_context": true, "continues": false}])
    );
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn an_archived_conversation_is_read_as_its_messages() -> TestResult {
    let fixture = Fixture::create().await?;
    let provider = answer(&json!({
        "summary": "A question and its answer.", "summary_message_ids": ["m-1", "m-2"],
        "decisions": [{"text": "Clone it.", "message_id": "m-2"}]
    }));
    let conversation = conversation_from_json(
        &json!({
            "ai_conversation_id": "018f0000-0000-7000-8000-000000000403",
            "provider": "chatgpt", "owner": OWNER, "title": "Borrowing",
            "messages": [
                {"external_message_id": "m-1", "author_role": "user",
                 "parts": [{"part_kind": "text", "text": "Explain."},
                           {"part_kind": "text", "text": "Briefly."}],
                 "parser_name": "chatgpt_export", "parser_version": "2026.08.1"},
                {"external_message_id": "m-2", "author_role": "assistant",
                 "parts": [{"part_kind": "markdown", "markdown": "**Clone** it."}],
                 "parser_name": "chatgpt_export", "parser_version": "2026.08.1"}
            ],
            "content_digest": digest('c'),
            "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
        })
        .to_string(),
    )?;
    FamilyPipeline::new(
        &fixture.database.database,
        &provider,
        &fixture.blobs(),
        Duration::from_secs(1),
    )
    .execute_archive(&conversation)
    .await?;
    let id = fixture.output().await?;
    let analysis = fixture.analysis(id).await?;
    assert_eq!(analysis["family"], "ai_archive_conversation");
    fixture
        .assert_found_by_source(
            id,
            "ai_archive_conversation",
            "018f0000-0000-7000-8000-000000000403",
            "Borrowing",
        )
        .await?;
    assert_eq!(
        analysis["citations"],
        json!([
            {"path": "/summary", "block_id": "m-1"},
            {"path": "/summary", "block_id": "m-2"},
            {"path": "/decisions/0", "block_id": "m-2"}
        ])
    );
    let document = fixture.document(id).await?;
    assert_eq!(document["title"], "Borrowing");
    assert_eq!(
        document["blocks"],
        json!([
            {"block_id": "m-1", "kind": "message", "role": "user",
             "text": "Explain.\nBriefly.", "in_context": true, "continues": false},
            {"block_id": "m-2", "kind": "message", "role": "assistant",
             "text": "**Clone** it.", "in_context": true, "continues": false}
        ])
    );
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn an_archived_project_is_read_as_its_fields() -> TestResult {
    let fixture = Fixture::create().await?;
    let inbox = SourceInbox::new(&fixture.database.database);
    let event_id = Uuid::now_v7();
    inbox
        .accept_ai_project(
            event_id,
            "ai_archive.project.added.v1",
            &serde_json::from_value(json!({
                "ai_archive_id": "018f0000-0000-7000-8000-000000000402",
                "provider": "chatgpt", "owner": OWNER,
                "source_export": {"owner_service": "ratatoskr-chatgpt", "digest": digest('d'),
                                  "media_type": "application/json", "length_bytes": 512},
                "imported_at": "2026-08-17T10:00:00Z",
                "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
            }))?,
            &serde_json::from_value(json!({
                "ai_project_id": "018f0000-0000-7000-8000-000000000404",
                "provider": "chatgpt", "title": "Rust learning",
                "instructions": "Keep examples concise.",
                "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
            }))?,
            &serde_json::from_value(digest('d'))?,
        )
        .await?;
    let provider = answer(&json!({
        "summary": "Learning Rust.", "topics": [], "evidence_excerpt": "examples concise"
    }));
    FamilyPipeline::new(
        &fixture.database.database,
        &provider,
        &fixture.blobs(),
        Duration::from_secs(1),
    )
    .execute_archive_project_event(&inbox, event_id)
    .await?;
    let id = fixture.output().await?;
    let analysis = fixture.analysis(id).await?;
    assert_eq!(analysis["family"], "ai_archive_project");
    fixture
        .assert_found_by_source(
            id,
            "ai_archive_project",
            "018f0000-0000-7000-8000-000000000404",
            "Rust learning",
        )
        .await?;
    assert_eq!(
        analysis["citations"],
        json!([{"path": "/evidence_excerpt", "block_id": "instructions"}])
    );
    assert_eq!(
        fixture.document(id).await?["blocks"],
        json!([
            {"block_id": "title", "kind": "heading", "level": 1, "text": "Rust learning",
             "in_context": true, "continues": false},
            {"block_id": "instructions", "kind": "paragraph", "text": "Keep examples concise.",
             "in_context": true, "continues": false}
        ])
    );
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_note_is_read_as_its_markdown() -> TestResult {
    let fixture = Fixture::create().await?;
    let file_id = Uuid::now_v7();
    let text = "# Plan\n\nBuy oats.";
    let provider = answer(&json!({
        "summary": "A plan.", "topics": [], "evidence_excerpt": "Buy oats"
    }));
    FamilyPipeline::new(
        &fixture.database.database,
        &provider,
        &fixture.blobs(),
        Duration::from_secs(1),
    )
    .execute_note(&NoteRevision {
        tenant: OWNER.parse()?,
        file_id,
        path: "home/Plan.md".to_owned(),
        blob: serde_json::from_value(json!({
            "owner_service": "ratatoskr-notes", "digest": digest('e'),
            "media_type": "text/markdown", "length_bytes": text.len()
        }))?,
        text: text.to_owned(),
    })
    .await?;
    let id = fixture.output().await?;
    let analysis = fixture.analysis(id).await?;
    assert_eq!(analysis["family"], "note");
    fixture
        .assert_found_by_source(id, "note", &file_id.to_string(), "Plan")
        .await?;
    assert_eq!(analysis["title"], "Plan");
    assert_eq!(
        analysis["citations"],
        json!([{"path": "/evidence_excerpt", "block_id": "note"}])
    );
    assert_eq!(
        fixture.document(id).await?["blocks"],
        json!([{"block_id": "note", "kind": "markdown", "text": text,
                "in_context": true, "continues": false}])
    );
    fixture.database.cleanup().await?;
    Ok(())
}

struct StaticReadme(&'static [u8]);

impl RepositoryReadmeResolver for StaticReadme {
    fn read_readme<'a>(
        &'a self,
        _: &'a BlobRef,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, RepositoryReadmeError>> + Send + 'a>> {
        Box::pin(ready(Ok(self.0.to_vec())))
    }
}

#[tokio::test]
async fn a_repository_is_read_as_its_metadata_and_readme() -> TestResult {
    let fixture = Fixture::create().await?;
    let readme = b"# Tool\n\nIt parses logs.";
    let request: RepositoryAnalysisRequested = serde_json::from_value(json!({
        "request_id": "018f0000-0000-7000-8000-000000000301",
        "owner": OWNER,
        "repository_id": "018f0000-0000-7000-8000-000000000302",
        "github_repository_numeric_id": 42,
        "source_revision": {
            "attributes_digest": digest('f'),
            "readme": {"state": "present", "content_ref": {
                "owner_service": "ratatoskr-github",
                "digest": {"algorithm": "sha256", "hex": hex::encode(Sha256::digest(readme))},
                "media_type": "text/markdown", "length_bytes": readme.len()
            }}
        },
        "repository_attributes": {
            "repository_full_name": "octocat/tool", "primary_language": "Rust"
        },
        "requested_contract": "repository_analysis",
        "idempotency_key": digest('0')
    }))?;
    let cause = EventCause {
        event_id: Uuid::now_v7(),
        correlation_id: "operation:018f0000-0000-7000-8000-000000000a03".parse()?,
    };
    let provider = answer(&json!({
        "summary": "A log parser.", "topics": [], "evidence_excerpt": "parses logs",
        "readme_evidence": "present"
    }));
    FamilyPipeline::new(
        &fixture.database.database,
        &provider,
        &fixture.blobs(),
        Duration::from_secs(1),
    )
    .execute_repository(&request, &cause, &StaticReadme(readme))
    .await?;
    let id = fixture.output().await?;
    let analysis = fixture.analysis(id).await?;
    assert_eq!(analysis["family"], "repository");
    fixture
        .assert_found_by_source(
            id,
            "repository",
            "018f0000-0000-7000-8000-000000000302",
            "octocat/tool",
        )
        .await?;
    assert_eq!(analysis["owner_context"], "ratatoskr-github");
    assert_eq!(
        analysis["citations"],
        json!([{"path": "/evidence_excerpt", "block_id": "readme"}])
    );
    let blocks = fixture.document(id).await?["blocks"].clone();
    assert_eq!(
        blocks,
        json!([
            {"block_id": "full_name", "kind": "heading", "level": 1, "text": "octocat/tool",
             "in_context": true, "continues": false},
            {"block_id": "primary_language", "kind": "paragraph", "text": "Rust",
             "in_context": true, "continues": false},
            {"block_id": "readme", "kind": "markdown", "text": "# Tool\n\nIt parses logs.",
             "in_context": true, "continues": false}
        ])
    );
    fixture.database.cleanup().await?;
    Ok(())
}
