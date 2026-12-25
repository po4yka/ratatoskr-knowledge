//! The fact that repairs an archived conversation or project after a privacy deletion takes the
//! analyses of the earlier revisions with it, before the new analysis runs.

use std::time::Duration;

use ratatoskr_ai_archive_contracts::{AiArchiveProvenance, AiArchiveTombstone, AiProject};
use ratatoskr_knowledge::test_support::archive::conversation_from_json;
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    AnalysisReadError, BlobStore, CollectionTarget, FamilyPipeline, ProviderResponse,
    ProviderUsage, ScriptedProvider, SearchQuery, SourceInbox, SourceInboxAdmission,
    add_collection_item, create_collection, create_tag, read_analysis, read_analysis_document,
    search_page, set_favorite, tag_analysis, tag_name,
};
use serde_json::json;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
const CONVERSATION: &str = "018f0000-0000-7000-8000-000000000403";
const PROJECT: &str = "018f0000-0000-7000-8000-000000000404";
const UPDATED: &str = "ai_archive.conversation.updated.v1";
/// Three archives, imported in this order.
const A: Import = Import(
    "018f0000-0000-7000-8000-0000000004a1",
    "2026-08-17T10:00:00Z",
);
const S: Import = Import(
    "018f0000-0000-7000-8000-0000000004a2",
    "2026-08-18T10:00:00Z",
);
const O: Import = Import(
    "018f0000-0000-7000-8000-0000000004a3",
    "2026-08-19T10:00:00Z",
);
/// Imported at the instant of the tombstones, and after them.
const AT_DELETION: Import = Import(
    "018f0000-0000-7000-8000-0000000004a4",
    "2026-08-27T06:00:00Z",
);
const LATER: Import = Import(
    "018f0000-0000-7000-8000-0000000004a5",
    "2026-09-01T10:00:00Z",
);
const TOMBSTONE: &str =
    include_str!("fixtures/ai_archive.subject.tombstoned.v1/conversation-tombstoned.json");

/// An archive and the time of its import.
#[derive(Clone, Copy)]
struct Import(&'static str, &'static str);

struct World {
    database: TestDatabase,
    root: TemporaryBlobRoot,
}

/// The id of the `order`th event that the archive service wrote.
fn event(order: u32) -> Uuid {
    Uuid::from_u128(0x018f_0000_0000_7000_8000_0000_0000_0b00 + u128::from(order))
}

fn provenance(import: Import) -> TestResult<AiArchiveProvenance> {
    Ok(serde_json::from_value(json!({
        "ai_archive_id": import.0, "provider": "chatgpt", "owner": OWNER,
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
    async fn create() -> TestResult<Self> {
        Ok(Self {
            database: TestDatabase::create().await?,
            root: TemporaryBlobRoot::create().await?,
        })
    }

    fn pool(&self) -> &sqlx::PgPool {
        self.database.database.pool()
    }

    fn inbox(&self) -> SourceInbox<'_> {
        SourceInbox::new(&self.database.database)
    }

    /// Delivers the conversation as the archive service states it in its `order`th event.
    async fn deliver(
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
                "ai_conversation_id": CONVERSATION, "provider": "chatgpt", "owner": OWNER,
                "title": title, "messages": messages,
                "content_digest": {"algorithm": "sha256", "hex": "0".repeat(64)},
                "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
            })
            .to_string(),
        )?;
        Ok(self
            .inbox()
            .accept_ai_conversation(event(order), UPDATED, &provenance(import)?, &conversation)
            .await?)
    }

    async fn delete_archive(&self, order: u32, import: Import) -> TestResult {
        let mut tombstone: AiArchiveTombstone = serde_json::from_str(TOMBSTONE)?;
        tombstone.ai_archive_id = import.0.parse()?;
        tombstone.subject = serde_json::from_value(json!({"subject_kind": "archive"}))?;
        self.inbox()
            .accept_ai_tombstone(event(order), "ai_archive.subject.tombstoned.v1", &tombstone)
            .await?;
        Ok(())
    }

    /// Analyses the conversation of one event and returns how many model calls that took.
    async fn analyse(&self, order: u32) -> TestResult<usize> {
        let provider = ScriptedProvider::new([Ok(ProviderResponse {
            bytes: json!({
                "summary": "One conversation.", "summary_message_ids": ["m-1"], "decisions": []
            })
            .to_string()
            .into_bytes(),
            request_id: None,
            usage: ProviderUsage {
                input_tokens: 20,
                output_tokens: 10,
            },
        })]);
        let blobs = BlobStore::new(self.root.path(), 65_536);
        FamilyPipeline::new(
            &self.database.database,
            &provider,
            &blobs,
            Duration::from_secs(5),
        )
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
    async fn found(&self, term: &str) -> TestResult<Option<Uuid>> {
        let page = search_page(self.pool(), &SearchQuery::new(OWNER, term, 10, 0)?).await?;
        assert!(page.results.len() <= 1);
        Ok(page.results.first().map(|hit| hit.analysis_id))
    }

    async fn count(&self, sql: &'static str) -> TestResult<i64> {
        Ok(sqlx::query_scalar(sql).fetch_one(self.pool()).await?)
    }

    async fn is_readable(&self, analysis: Uuid) -> TestResult<bool> {
        let database = &self.database.database;
        let view = read_analysis(database, OWNER, analysis).await;
        let document = read_analysis_document(database, OWNER, analysis, 0).await;
        match (view, document) {
            (Ok(_), Ok(_)) => Ok(true),
            (Err(AnalysisReadError::NotFound), Err(AnalysisReadError::NotFound)) => Ok(false),
            other => Err(format!("{other:?}").into()),
        }
    }

    /// Whether `text` is left in a table that holds what was derived from a source.
    async fn holds(&self, text: &str) -> TestResult<bool> {
        Ok(sqlx::query_scalar(
            "select exists (select 1 from knowledge.source_analysis_inbox i
                            where strpos(i::text, $1) > 0)
                 or exists (select 1 from knowledge.search_documents d
                            where strpos(d::text, $1) > 0)
                 or exists (select 1 from knowledge.search_projection_inputs p
                            where strpos(p::text, $1) > 0)
                 or exists (select 1 from knowledge.embedding_chunks c
                            where strpos(c.chunk_text, $1) > 0)
                 or exists (select 1 from knowledge.analysis_outputs o
                            where strpos(o::text, $1) > 0)",
        )
        .bind(text)
        .fetch_one(self.pool())
        .await?)
    }

    /// The head and its delivery are there, and it is the only one.
    async fn assert_only_delivery(&self, order: u32) -> TestResult {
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

/// The archive S had the deleted text, and the later archive O was announced with it because the
/// row of the conversation held it.
async fn text_in_another_archive(world: &World) -> TestResult<Uuid> {
    world.deliver(1, A, "Notes", &["Old"]).await?;
    world.analyse(1).await?;
    world.deliver(2, S, "Notes", &["Secret"]).await?;
    world.analyse(2).await?;
    world.deliver(3, O, "Notes", &["Secret", "Second"]).await?;
    world.analyse(3).await?;
    Ok(world.found("Secret").await?.ok_or("not shown")?)
}

/// The same after the deletion of S. The tombstone names S only.
async fn deleted_text_in_another_archive(world: &World) -> TestResult<Uuid> {
    let shown = text_in_another_archive(world).await?;
    world.delete_archive(4, S).await?;
    assert_eq!(
        world.found("Secret").await?,
        Some(shown),
        "O still holds it"
    );
    Ok(shown)
}

#[tokio::test]
async fn a_repair_removes_the_deleted_text_before_the_new_analysis() -> TestResult {
    let world = World::create().await?;
    let shown = deleted_text_in_another_archive(&world).await?;

    // The repair names the earliest archive, which was imported before O.
    let repair = ["Old", "Second"];
    assert_eq!(
        world.deliver(5, A, "Notes", &repair).await?,
        SourceInboxAdmission::AcceptedCurrent
    );

    assert_eq!(world.found("Secret").await?, None);
    assert!(!world.is_readable(shown).await?);
    assert!(!world.holds("Secret").await?);
    for table in [
        "select count(*) from knowledge.embedding_chunks",
        "select count(*) from knowledge.analysis_attempts",
        "select count(*) from knowledge.analysis_runs",
        "select count(*) from knowledge.source_refs",
    ] {
        assert_eq!(world.count(table).await?, 0, "{table}");
    }
    assert!(
        world
            .count("select count(*) from knowledge.blob_erasure_queue")
            .await?
            > 0,
        "the raw responses are queued for erasure"
    );
    world.assert_only_delivery(5).await?;

    // The process stopped before the analysis: the redelivery finds the head and its text.
    assert_eq!(
        world.deliver(5, A, "Notes", &repair).await?,
        SourceInboxAdmission::Duplicate
    );
    world.assert_only_delivery(5).await?;
    assert_eq!(world.analyse(5).await?, 1);
    let new = world.found("Second").await?.ok_or("not shown")?;
    assert!(world.is_readable(new).await?);

    // The tombstone is older than the head now, so a later import is an ordinary revision.
    world
        .deliver(6, O, "Notes", &["Old", "Second", "Third"])
        .await?;
    assert_eq!(world.found("Second").await?, Some(new));
    world.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn without_a_deletion_the_old_analysis_answers_until_the_new_one_is_there() -> TestResult {
    let world = World::create().await?;
    world.deliver(1, A, "Notes", &["Old"]).await?;
    world.analyse(1).await?;
    let old = world.found("Old").await?.ok_or("not shown")?;

    world.deliver(2, O, "Notes", &["New"]).await?;
    assert_eq!(world.found("Old").await?, Some(old));
    assert!(world.is_readable(old).await?);
    assert_eq!(
        world
            .count("select count(*) from knowledge.embedding_chunks")
            .await?,
        1
    );

    world.analyse(2).await?;
    assert_eq!(world.found("Old").await?, None);
    assert!(world.found("New").await?.is_some());
    world.database.cleanup().await?;
    Ok(())
}

/// An import after the deletion is an ordinary revision: the head before it was right already.
#[tokio::test]
async fn a_later_import_after_a_deletion_keeps_the_analysis_until_the_new_one_is_there()
-> TestResult {
    let world = World::create().await?;
    world.deliver(1, O, "Notes", &["Secret"]).await?;
    world.analyse(1).await?;
    let secret = world.found("Secret").await?.ok_or("not shown")?;
    world.deliver(2, A, "Notes", &["Old"]).await?;
    world.analyse(2).await?;
    let old = world.found("Old").await?.ok_or("not shown")?;
    let tag = create_tag(world.pool(), OWNER, tag_name("kept")?).await?;
    tag_analysis(world.pool(), OWNER, tag, old).await?;
    world.delete_archive(3, S).await?;

    world.deliver(4, LATER, "Notes", &["Old", "Later"]).await?;

    assert_eq!(world.found("Old").await?, Some(old));
    let view = read_analysis(&world.database.database, OWNER, old).await?;
    assert_eq!(view.tags.len(), 1);
    assert!(!world.is_readable(secret).await?, "an older revision goes");
    assert!(!world.holds("Secret").await?);

    assert_eq!(world.analyse(4).await?, 1);
    let new = world.found("Later").await?.ok_or("not shown")?;
    let view = read_analysis(&world.database.database, OWNER, new).await?;
    assert_eq!(view.tags.len(), 1, "the tag is on the new analysis");
    world.database.cleanup().await?;
    Ok(())
}

/// The repair of an archive that was never announced carries the instant of the deletion.
#[tokio::test]
async fn a_fact_with_the_instant_of_the_tombstone_is_a_repair() -> TestResult {
    let world = World::create().await?;
    deleted_text_in_another_archive(&world).await?;
    world.deliver(5, AT_DELETION, "Notes", &["Old"]).await?;
    assert!(!world.holds("Secret").await?);
    world.database.cleanup().await?;
    Ok(())
}

/// The repair failed at first, and a later import overtook it. The later import spared the head
/// before it, because nothing said that the repair was still to come.
#[tokio::test]
async fn a_repair_that_a_later_import_overtook_still_removes_the_deleted_text() -> TestResult {
    let world = World::create().await?;
    deleted_text_in_another_archive(&world).await?;
    world.deliver(6, LATER, "Notes", &["Old", "Later"]).await?;
    assert!(world.holds("Secret").await?);

    assert_eq!(
        world.deliver(5, A, "Notes", &["Old"]).await?,
        SourceInboxAdmission::AcceptedHistorical
    );

    assert!(!world.holds("Secret").await?);
    assert!(world.inbox().is_current_head(event(6)).await?);
    assert_eq!(world.analyse(6).await?, 1);
    assert!(world.found("Later").await?.is_some());
    world.database.cleanup().await?;
    Ok(())
}

/// The tombstone failed at first, and its repair was handled before it.
#[tokio::test]
async fn a_tombstone_after_its_repair_removes_the_deleted_text() -> TestResult {
    let world = World::create().await?;
    let secret = text_in_another_archive(&world).await?;
    world.deliver(5, A, "Notes", &["Old", "Second"]).await?;
    assert_eq!(world.found("Secret").await?, Some(secret));

    world.delete_archive(4, S).await?;

    assert_eq!(world.found("Secret").await?, None);
    assert!(!world.is_readable(secret).await?);
    assert!(!world.holds("Secret").await?);
    world.assert_only_delivery(5).await?;
    assert_eq!(world.analyse(5).await?, 1);
    assert!(world.found("Second").await?.is_some());
    world.database.cleanup().await?;
    Ok(())
}

/// The repair has its analysis when the tombstone comes. That analysis stays.
#[tokio::test]
async fn a_tombstone_after_an_analysed_repair_keeps_that_analysis() -> TestResult {
    let world = World::create().await?;
    let secret = text_in_another_archive(&world).await?;
    world.deliver(5, A, "Notes", &["Old", "Second"]).await?;
    world.analyse(5).await?;
    let new = world.found("Second").await?.ok_or("not shown")?;

    world.delete_archive(4, S).await?;

    assert!(!world.is_readable(secret).await?);
    assert!(!world.holds("Secret").await?);
    assert_eq!(world.found("Second").await?, Some(new));
    assert!(world.is_readable(new).await?);
    world.database.cleanup().await?;
    Ok(())
}

/// The repair and a later import were both handled before the tombstone.
#[tokio::test]
async fn a_late_tombstone_finds_its_repair_behind_a_later_import() -> TestResult {
    let world = World::create().await?;
    let secret = text_in_another_archive(&world).await?;
    world.deliver(5, A, "Notes", &["Old"]).await?;
    world.deliver(6, LATER, "Notes", &["Old", "Later"]).await?;
    assert_eq!(world.found("Secret").await?, Some(secret));

    world.delete_archive(4, S).await?;

    assert!(!world.holds("Secret").await?);
    assert!(world.inbox().is_current_head(event(6)).await?);
    world.database.cleanup().await?;
    Ok(())
}

/// No fact repairs the conversation, so the deletion did not touch it.
#[tokio::test]
async fn a_late_tombstone_leaves_a_later_import_and_the_analysis_before_it() -> TestResult {
    let world = World::create().await?;
    world.deliver(1, A, "Notes", &["Old"]).await?;
    world.analyse(1).await?;
    let old = world.found("Old").await?.ok_or("not shown")?;
    world.deliver(5, LATER, "Notes", &["Old", "Later"]).await?;

    world.delete_archive(4, S).await?;

    assert_eq!(world.found("Old").await?, Some(old));
    assert!(world.is_readable(old).await?);
    assert!(world.inbox().is_current_head(event(5)).await?);
    world.database.cleanup().await?;
    Ok(())
}

/// The tombstone took the head, and an older revision under another archive had the text too.
#[tokio::test]
async fn a_repair_removes_older_revisions_when_the_deletion_took_the_head() -> TestResult {
    let world = World::create().await?;
    world.deliver(1, O, "Notes", &["Secret"]).await?;
    world.analyse(1).await?;
    let older = world.found("Secret").await?.ok_or("not shown")?;
    world.deliver(2, S, "Notes", &["Secret", "More"]).await?;
    world.analyse(2).await?;
    world.delete_archive(3, S).await?;

    world.deliver(4, A, "Notes", &["Old"]).await?;

    assert!(!world.is_readable(older).await?);
    assert!(!world.holds("Secret").await?);
    world.assert_only_delivery(4).await?;
    world.database.cleanup().await?;
    Ok(())
}

/// A deletion that is delivered before an older fact covers that fact too.
#[tokio::test]
async fn the_order_of_the_events_decides_and_not_their_arrival() -> TestResult {
    let world = World::create().await?;
    world.delete_archive(2, S).await?;
    world.deliver(1, O, "Notes", &["Secret"]).await?;
    world.analyse(1).await?;

    world.deliver(3, A, "Notes", &["Old"]).await?;

    assert!(!world.holds("Secret").await?);
    world.assert_only_delivery(3).await?;
    world.database.cleanup().await?;
    Ok(())
}

/// The text that is left was analysed before the deleted text came. That analysis says nothing of
/// the deleted text, so it stays, and what the user keeps goes to it.
#[tokio::test]
async fn an_analysis_of_the_text_that_is_left_stays_and_takes_the_tags() -> TestResult {
    let world = World::create().await?;
    world.deliver(1, A, "Notes", &["Old"]).await?;
    world.analyse(1).await?;
    let old = world.found("Old").await?.ok_or("not shown")?;
    world.deliver(2, O, "Notes", &["Secret"]).await?;
    world.analyse(2).await?;
    let secret = world.found("Secret").await?.ok_or("not shown")?;
    let tag = create_tag(world.pool(), OWNER, tag_name("kept")?).await?;
    tag_analysis(world.pool(), OWNER, tag, secret).await?;
    set_favorite(world.pool(), OWNER, secret, true).await?;
    let list = create_collection(world.pool(), OWNER, "List").await?;
    let place = CollectionTarget::Analysis(secret);
    add_collection_item(world.pool(), OWNER, list, place, None).await?;
    world.delete_archive(3, S).await?;

    world.deliver(4, A, "Notes", &["Old"]).await?;

    assert!(!world.holds("Secret").await?);
    assert!(!world.is_readable(secret).await?);
    let view = read_analysis(&world.database.database, OWNER, old).await?;
    assert_eq!((view.tags.len(), view.favorite), (1, true));
    assert_eq!(
        world
            .count("select count(*) from knowledge.collection_items")
            .await?,
        1
    );
    assert_eq!(world.analyse(4).await?, 0, "no second model call");
    assert_eq!(world.found("Old").await?, Some(old));
    world.database.cleanup().await?;
    Ok(())
}

/// The digest of a conversation does not cover its title.
#[tokio::test]
async fn an_analysis_with_another_title_goes_although_its_messages_are_the_same() -> TestResult {
    let world = World::create().await?;
    world.deliver(1, A, "Secret", &["Old"]).await?;
    world.analyse(1).await?;
    world.delete_archive(2, S).await?;

    world.deliver(3, A, "Notes", &["Old"]).await?;

    assert!(!world.holds("Secret").await?);
    assert_eq!(world.analyse(3).await?, 1);
    assert!(world.found("Notes").await?.is_some());
    world.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_repair_of_a_project_removes_the_deleted_text() -> TestResult {
    let world = World::create().await?;
    for (order, import, title) in [(1, O, "Secret"), (3, A, "Old")] {
        let project: AiProject = serde_json::from_value(json!({
            "ai_project_id": PROJECT, "provider": "chatgpt", "title": title,
            "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
        }))?;
        let digest = serde_json::from_value(json!({
            "algorithm": "sha256", "hex": order.to_string().repeat(64)
        }))?;
        let admitted = world
            .inbox()
            .accept_ai_project(
                event(order),
                "ai_archive.project.updated.v1",
                &provenance(import)?,
                &project,
                &digest,
            )
            .await?;
        assert_eq!(admitted, SourceInboxAdmission::AcceptedCurrent);
        if order == 1 {
            world.delete_archive(2, S).await?;
        }
    }
    assert!(!world.holds("Secret").await?);
    world.assert_only_delivery(3).await?;
    world.database.cleanup().await?;
    Ok(())
}
