//! One archived conversation as an archive service states it, deletes it and states it again.
#![allow(
    dead_code,
    reason = "each test binary that shares this module uses a part of it"
)]

use std::time::Duration;

use ratatoskr_ai_archive_contracts::{AiArchiveProvenance, AiArchiveTombstone, AiProject};
use ratatoskr_knowledge::test_support::archive::conversation_from_json;
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    AnalysisReadError, BlobStore, FamilyPipeline, ProviderResponse, ProviderUsage,
    ScriptedProvider, SearchQuery, SourceInbox, SourceInboxAdmission, read_analysis,
    read_analysis_document, search_page,
};
use serde_json::json;
use uuid::Uuid;

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

pub(crate) const OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
pub(crate) const CONVERSATION: &str = "018f0000-0000-7000-8000-000000000403";
pub(crate) const PROJECT: &str = "018f0000-0000-7000-8000-000000000404";
pub(crate) const UPDATED: &str = "ai_archive.conversation.updated.v1";
/// Three archives, imported in this order.
pub(crate) const A: Import = Import(
    "018f0000-0000-7000-8000-0000000004a1",
    "2026-08-17T10:00:00Z",
);
pub(crate) const S: Import = Import(
    "018f0000-0000-7000-8000-0000000004a2",
    "2026-08-18T10:00:00Z",
);
pub(crate) const O: Import = Import(
    "018f0000-0000-7000-8000-0000000004a3",
    "2026-08-19T10:00:00Z",
);
/// Imported at the instant of the tombstones, and after them.
pub(crate) const AT_DELETION: Import = Import(
    "018f0000-0000-7000-8000-0000000004a4",
    "2026-08-27T06:00:00Z",
);
pub(crate) const LATER: Import = Import(
    "018f0000-0000-7000-8000-0000000004a5",
    "2026-09-01T10:00:00Z",
);
pub(crate) const TOMBSTONE: &str =
    include_str!("../fixtures/ai_archive.subject.tombstoned.v1/conversation-tombstoned.json");

/// An archive and the time of its import.
#[derive(Clone, Copy)]
pub(crate) struct Import(pub(crate) &'static str, pub(crate) &'static str);

pub(crate) struct World {
    pub(crate) database: TestDatabase,
    root: TemporaryBlobRoot,
    /// Whose conversation the next calls are about, and which one.
    pub(crate) owner: &'static str,
    pub(crate) conversation: &'static str,
}

/// A provider that gives one answer.
fn answer(value: &serde_json::Value) -> ScriptedProvider {
    ScriptedProvider::new([Ok(ProviderResponse {
        bytes: value.to_string().into_bytes(),
        request_id: None,
        usage: ProviderUsage {
            input_tokens: 20,
            output_tokens: 10,
        },
    })])
}

/// The id of the `order`th event that the archive service wrote.
pub(crate) fn event(order: u32) -> Uuid {
    Uuid::from_u128(0x018f_0000_0000_7000_8000_0000_0000_0b00 + u128::from(order))
}

pub(crate) fn provenance(owner: &str, import: Import) -> TestResult<AiArchiveProvenance> {
    Ok(serde_json::from_value(json!({
        "ai_archive_id": import.0, "provider": "chatgpt", "owner": owner,
        "source_export": {
            "owner_service": "ratatoskr-chatgpt",
            "digest": {"algorithm": "sha256", "hex": "0".repeat(64)},
            "media_type": "application/json", "length_bytes": 512
        },
        "imported_at": import.1,
        "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
    }))?)
}

impl World {
    pub(crate) async fn create() -> TestResult<Self> {
        Ok(Self {
            database: TestDatabase::create().await?,
            root: TemporaryBlobRoot::create().await?,
            owner: OWNER,
            conversation: CONVERSATION,
        })
    }

    pub(crate) fn pool(&self) -> &sqlx::PgPool {
        self.database.database.pool()
    }

    pub(crate) fn inbox(&self) -> SourceInbox<'_> {
        SourceInbox::new(&self.database.database)
    }

    /// Delivers the conversation as the archive service states it in its `order`th event.
    pub(crate) async fn deliver(
        &self,
        order: u32,
        import: Import,
        title: &str,
        texts: &[&str],
    ) -> TestResult<SourceInboxAdmission> {
        let messages: Vec<_> = texts
            .iter()
            .enumerate()
            .map(|(index, text)| {
                json!({
                    "external_message_id": format!("m-{}", index + 1), "author_role": "user",
                    "parts": [{"part_kind": "text", "text": text}],
                    "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
                })
            })
            .collect();
        let conversation = conversation_from_json(
            &json!({
                "ai_conversation_id": self.conversation, "provider": "chatgpt", "owner": self.owner,
                "title": title, "messages": messages,
                "content_digest": {"algorithm": "sha256", "hex": "0".repeat(64)},
                "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
            })
            .to_string(),
        )?;
        Ok(self
            .inbox()
            .accept_ai_conversation(
                event(order),
                UPDATED,
                &provenance(self.owner, import)?,
                &conversation,
            )
            .await?)
    }

    pub(crate) async fn delete_archive(&self, order: u32, import: Import) -> TestResult {
        self.delete(order, import, json!({"subject_kind": "archive"}))
            .await
    }

    pub(crate) async fn delete_conversation(&self, order: u32, import: Import) -> TestResult {
        let subject = json!({
            "subject_kind": "conversation", "ai_conversation_id": self.conversation
        });
        self.delete(order, import, subject).await
    }

    async fn delete(&self, order: u32, import: Import, subject: serde_json::Value) -> TestResult {
        let mut tombstone: AiArchiveTombstone = serde_json::from_str(TOMBSTONE)?;
        tombstone.ai_archive_id = import.0.parse()?;
        tombstone.owner = self.owner.parse()?;
        tombstone.subject = serde_json::from_value(subject)?;
        self.inbox()
            .accept_ai_tombstone(event(order), "ai_archive.subject.tombstoned.v1", &tombstone)
            .await?;
        Ok(())
    }

    /// Delivers the project of the owner, with a digest of its own for each event.
    pub(crate) async fn deliver_project(
        &self,
        order: u32,
        import: Import,
        title: &str,
    ) -> TestResult {
        let project: AiProject = serde_json::from_value(json!({
            "ai_project_id": PROJECT, "provider": "chatgpt", "title": title,
            "instructions": "Learn borrow checking.",
            "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
        }))?;
        let digest = serde_json::from_value(json!({
            "algorithm": "sha256", "hex": format!("{order:064x}")
        }))?;
        let admitted = self
            .inbox()
            .accept_ai_project(
                event(order),
                "ai_archive.project.updated.v1",
                &provenance(self.owner, import)?,
                &project,
                &digest,
            )
            .await?;
        assert_eq!(admitted, SourceInboxAdmission::AcceptedCurrent);
        Ok(())
    }

    pub(crate) async fn analyse_project(&self, order: u32) -> TestResult {
        let provider = answer(&json!({
            "summary": "Rust notes.", "topics": ["rust"], "evidence_excerpt": "borrow checking"
        }));
        let blobs = BlobStore::new(self.root.path(), 65_536);
        self.pipeline(&provider, &blobs)
            .execute_archive_project_event(&self.inbox(), event(order))
            .await?;
        Ok(())
    }

    /// Runs an analysis whose answers are all wrong.
    pub(crate) async fn fail_to_analyse(&self, order: u32) -> TestResult {
        let provider = answer(&json!({"summary": 1}));
        let blobs = BlobStore::new(self.root.path(), 65_536);
        let failed = self
            .pipeline(&provider, &blobs)
            .execute_archive_event(&self.inbox(), event(order))
            .await;
        assert!(failed.is_err());
        Ok(())
    }

    fn pipeline<'a>(
        &'a self,
        provider: &'a ScriptedProvider,
        blobs: &'a BlobStore,
    ) -> FamilyPipeline<'a, ScriptedProvider> {
        let limit = Duration::from_secs(5);
        FamilyPipeline::new(&self.database.database, provider, blobs, limit)
    }

    /// Analyses the conversation of one event and returns how many model calls that took.
    pub(crate) async fn analyse(&self, order: u32) -> TestResult<usize> {
        let provider = answer(&json!({
            "summary": "One conversation.", "summary_message_ids": ["m-1"], "decisions": []
        }));
        let blobs = BlobStore::new(self.root.path(), 65_536);
        self.pipeline(&provider, &blobs)
            .execute_archive_event(&self.inbox(), event(order))
            .await?;
        // The indexer embeds what search shows.
        sqlx::query(
            "insert into knowledge.embedding_chunks (
                 embedding_chunk_id, source_ref_id, output_id, tenant_ref, owner_context,
                 document_id, ordinal, chunk_text, chunk_digest_hex, chunking_version, provider,
                 model, dimensions, prompt_version, embedding)
             select gen_random_uuid(), source_ref_id, latest_output_id, tenant_ref, owner_context,
                    document_id, 0, body, repeat('0', 64), 'chunking', 'scripted', 'scripted',
                    1536, 'none.v1', array_fill(0.1, array[1536])::vector
             from knowledge.search_documents
             on conflict do nothing",
        )
        .execute(self.pool())
        .await?;
        Ok(provider.call_count()?)
    }

    /// The analysis that search shows for `term`.
    pub(crate) async fn found(&self, term: &str) -> TestResult<Option<Uuid>> {
        let page = search_page(self.pool(), &SearchQuery::new(self.owner, term, 10, 0)?).await?;
        assert!(page.results.len() <= 1);
        Ok(page.results.first().map(|hit| hit.analysis_id))
    }

    pub(crate) async fn count(&self, sql: &'static str) -> TestResult<i64> {
        Ok(sqlx::query_scalar(sql).fetch_one(self.pool()).await?)
    }

    pub(crate) async fn is_readable(&self, analysis: Uuid) -> TestResult<bool> {
        let database = &self.database.database;
        let view = read_analysis(database, self.owner, analysis).await;
        let document = read_analysis_document(database, self.owner, analysis, 0).await;
        match (view, document) {
            (Ok(_), Ok(_)) => Ok(true),
            (Err(AnalysisReadError::NotFound), Err(AnalysisReadError::NotFound)) => Ok(false),
            other => Err(format!("{other:?}").into()),
        }
    }

    /// Whether `text` is left in a table that holds what was derived from a source.
    pub(crate) async fn holds(&self, text: &str) -> TestResult<bool> {
        Ok(sqlx::query_scalar(
            "select exists (select 1 from knowledge.source_analysis_inbox i
                            where strpos(i::text, $1) > 0)
                 or exists (select 1 from knowledge.search_documents d
                            where strpos(d::text, $1) > 0)
                 or exists (select 1 from knowledge.search_projection_inputs p
                            where strpos(p::text, $1) > 0)
                 or exists (select 1 from knowledge.embedding_chunks c
                            where strpos(c.chunk_text, $1) > 0)
                 or exists (select 1 from knowledge.waiting_sources w
                            where strpos(w::text, $1) > 0)
                 or exists (select 1 from knowledge.waiting_taggings t
                            where strpos(t::text, $1) > 0)
                 or exists (select 1 from knowledge.collection_items c
                            where strpos(c::text, $1) > 0)
                 or exists (select 1 from knowledge.analysis_outputs o
                            where strpos(o::text, $1) > 0)",
        )
        .bind(text)
        .fetch_one(self.pool())
        .await?)
    }

    /// The head and its delivery are there, and it is the only one.
    pub(crate) async fn assert_only_delivery(&self, order: u32) -> TestResult {
        assert!(self.inbox().is_current_head(event(order)).await?);
        let deliveries: Vec<Uuid> = sqlx::query_scalar(
            "select event_id from knowledge.source_analysis_inbox
             where subject <> 'ai_archive.subject.tombstoned.v1'",
        )
        .fetch_all(self.pool())
        .await?;
        assert_eq!(deliveries, [event(order)]);
        Ok(())
    }
}
