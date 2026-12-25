//! The order of deliveries of one source: the event id, a `UUIDv7` that the producer mints when it
//! writes the fact (XR-021 CONTRACTS.md R5-08 rule 2).
//!
//! The time of a post is the one of the device or service where it was saved, so it orders nothing.
//!
//! A survivor re-announcement after a privacy deletion names the earliest retained archive that
//! presented the text which is left, with the `imported_at` of that archive. That can be before the
//! import of the fact Knowledge already holds, so the import time orders nothing either.

use std::time::Duration;

use ratatoskr_ai_archive_contracts::AiArchiveProvenance;
use ratatoskr_knowledge::test_support::archive::conversation_from_json;
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    BlobStore, FamilyPipeline, ProviderResponse, ProviderUsage, ScriptedProvider, SourceInbox,
    SourceInboxAdmission,
};
use ratatoskr_social_contracts::SocialSourceSnapshot;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const SOCIAL: &str = r#"{
  "social_source_id":"018f0000-0000-7000-8000-000000000201",
  "platform":"x", "external_post_id":"1234567890123456789",
  "owner":"user:018f0000-0000-7000-8000-000000000005",
  "captured_at":"2026-08-17T10:00:00Z", "text":"A useful post.",
  "content_digest":{"algorithm":"sha256","hex":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
  "acquisition":"official_api", "saved_authority":"authoritative_platform_state",
  "completeness":"complete", "upstream_availability":"available"
}"#;

const ARCHIVE_PROVENANCE: &str = r#"{
  "ai_archive_id":"018f0000-0000-7000-8000-000000000402",
  "provider":"chatgpt", "owner":"user:018f0000-0000-7000-8000-000000000005",
  "source_export":{"owner_service":"ratatoskr-chatgpt","digest":{"algorithm":"sha256","hex":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},"media_type":"application/json","length_bytes":512},
  "imported_at":"2026-08-17T10:00:00Z", "parser_name":"chatgpt_export", "parser_version":"2026.08.1"
}"#;

const EARLIEST: &str = "018f0000-0000-7000-8000-000000000a00";
const EARLIER: &str = "018f0000-0000-7000-8000-000000000a01";
const LATER: &str = "018f0000-0000-7000-8000-000000000a02";
const CAPTURED: &str = "social.source.captured.v1";

fn snapshot(
    captured_at: &str,
    digest_digit: char,
) -> Result<SocialSourceSnapshot, Box<dyn std::error::Error>> {
    snapshot_with_text(captured_at, digest_digit, "A useful post.")
}

fn snapshot_with_text(
    captured_at: &str,
    digest_digit: char,
    text: &str,
) -> Result<SocialSourceSnapshot, Box<dyn std::error::Error>> {
    let mut value: serde_json::Value = serde_json::from_str(SOCIAL)?;
    if let Some(object) = value.as_object_mut() {
        object.insert("text".to_owned(), serde_json::json!(text));
        object.insert("captured_at".to_owned(), serde_json::json!(captured_at));
        object.insert(
            "content_digest".to_owned(),
            serde_json::json!({
                "algorithm": "sha256",
                "hex": digest_digit.to_string().repeat(64),
            }),
        );
    }
    Ok(serde_json::from_value(value)?)
}

fn analysis() -> ProviderResponse {
    ProviderResponse {
        bytes: br#"{"summary":"Useful post.","topics":["rust"],"evidence_excerpt":"useful post","confidence":"grounded"}"#
            .to_vec(),
        request_id: Some("head-order".to_owned()),
        usage: ProviderUsage {
            input_tokens: 5,
            output_tokens: 5,
        },
    }
}

fn id(text: &str) -> Result<uuid::Uuid, uuid::Error> {
    uuid::Uuid::parse_str(text)
}

async fn head(database: &TestDatabase) -> Result<(String, uuid::Uuid), sqlx::Error> {
    sqlx::query_as("select content_digest_hex, inbox_event_id from knowledge.source_analysis_heads")
        .fetch_one(database.database.pool())
        .await
}

#[tokio::test]
async fn an_equal_time_delivery_with_a_later_event_id_replaces_the_head_and_is_analysed()
-> TestResult {
    let database = TestDatabase::create().await?;
    let root = TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(root.path(), 65_536);
    let inbox = SourceInbox::new(&database.database);
    let provider = ScriptedProvider::new([Ok(analysis()), Ok(analysis())]);
    let pipeline = FamilyPipeline::new(
        &database.database,
        &provider,
        &blobs,
        Duration::from_secs(1),
    );

    let first = snapshot("2026-08-17T10:00:00Z", 'a')?;
    assert_eq!(
        inbox.accept_social(id(EARLIER)?, CAPTURED, &first).await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    pipeline.execute_social_event(&inbox, id(EARLIER)?).await?;

    let second = snapshot("2026-08-17T10:00:00Z", 'b')?;
    assert_eq!(
        inbox.accept_social(id(LATER)?, CAPTURED, &second).await?,
        SourceInboxAdmission::AcceptedCurrent,
        "an equal instant with a later event id is the newer delivery"
    );
    assert!(inbox.is_current_head(id(LATER)?).await?);
    assert!(!inbox.is_current_head(id(EARLIER)?).await?);
    assert_eq!(head(&database).await?, ("b".repeat(64), id(LATER)?));
    pipeline.execute_social_event(&inbox, id(LATER)?).await?;

    assert_eq!(
        provider.call_count()?,
        2,
        "the changed digest is analysed again"
    );
    let revisions: i64 = sqlx::query_scalar("select count(*) from knowledge.source_refs")
        .fetch_one(database.database.pool())
        .await?;
    assert_eq!(revisions, 2);
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn an_equal_time_delivery_with_an_earlier_event_id_delivered_second_stays_historical()
-> TestResult {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);

    assert_eq!(
        inbox
            .accept_social(
                id(LATER)?,
                CAPTURED,
                &snapshot("2026-08-17T10:00:00Z", 'b')?
            )
            .await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    assert_eq!(
        inbox
            .accept_social(
                id(EARLIER)?,
                CAPTURED,
                &snapshot("2026-08-17T10:00:00Z", 'a')?
            )
            .await?,
        SourceInboxAdmission::AcceptedHistorical
    );

    assert!(inbox.is_current_head(id(LATER)?).await?);
    assert_eq!(head(&database).await?, ("b".repeat(64), id(LATER)?));
    database.cleanup().await?;
    Ok(())
}

/// An unchanged digest moves the head (the delivery is the newer one) but not the analysis: the
/// analysis revision is keyed by the digest, so the provider is not called again.
#[tokio::test]
async fn an_equal_time_delivery_with_an_equal_digest_keeps_the_analysis() -> TestResult {
    let database = TestDatabase::create().await?;
    let root = TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(root.path(), 65_536);
    let inbox = SourceInbox::new(&database.database);
    let provider = ScriptedProvider::new([Ok(analysis())]);
    let pipeline = FamilyPipeline::new(
        &database.database,
        &provider,
        &blobs,
        Duration::from_secs(1),
    );

    let same = snapshot("2026-08-17T10:00:00Z", 'a')?;
    inbox.accept_social(id(EARLIER)?, CAPTURED, &same).await?;
    pipeline.execute_social_event(&inbox, id(EARLIER)?).await?;
    assert_eq!(
        inbox.accept_social(id(LATER)?, CAPTURED, &same).await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    pipeline.execute_social_event(&inbox, id(LATER)?).await?;

    assert_eq!(
        provider.call_count()?,
        1,
        "an unchanged digest is not analysed again"
    );
    let runs: i64 = sqlx::query_scalar("select count(*) from knowledge.analysis_runs")
        .fetch_one(database.database.pool())
        .await?;
    assert_eq!(runs, 1);
    database.cleanup().await?;
    Ok(())
}

/// The clock of the browser that saved the post first was one day ahead.
#[tokio::test]
async fn the_later_fact_about_a_post_is_current_whatever_its_capture_time_says() -> TestResult {
    let database = TestDatabase::create().await?;
    let root = TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(root.path(), 65_536);
    let inbox = SourceInbox::new(&database.database);
    let provider = ScriptedProvider::new([Ok(analysis()), Ok(analysis())]);
    let pipeline = FamilyPipeline::new(
        &database.database,
        &provider,
        &blobs,
        Duration::from_secs(1),
    );
    let ahead = snapshot_with_text("2026-08-18T10:00:00Z", 'a', "A useful post about zanzibar.")?;
    let edited = snapshot_with_text("2026-08-17T11:00:00Z", 'b', "A useful post about quokkas.")?;

    inbox.accept_social(id(EARLIER)?, CAPTURED, &ahead).await?;
    pipeline.execute_social_event(&inbox, id(EARLIER)?).await?;
    assert_eq!(
        inbox.accept_social(id(LATER)?, CAPTURED, &edited).await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    pipeline.execute_social_event(&inbox, id(LATER)?).await?;

    assert_eq!(head(&database).await?, ("b".repeat(64), id(LATER)?));
    assert_eq!(provider.call_count()?, 2, "the changed text is analysed");
    assert_eq!(searchable(&database, "quokkas").await?, 1);
    assert_eq!(searchable(&database, "zanzibar").await?, 0);
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn an_earlier_fact_that_arrives_late_is_historical_whatever_its_capture_time_says()
-> TestResult {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);

    inbox
        .accept_social(
            id(LATER)?,
            CAPTURED,
            &snapshot("2026-08-17T11:00:00Z", 'b')?,
        )
        .await?;
    assert_eq!(
        inbox
            .accept_social(
                id(EARLIER)?,
                CAPTURED,
                &snapshot("2026-08-18T10:00:00Z", 'a')?
            )
            .await?,
        SourceInboxAdmission::AcceptedHistorical
    );
    assert_eq!(head(&database).await?, ("b".repeat(64), id(LATER)?));
    database.cleanup().await?;
    Ok(())
}

/// The third fact names a later import than the repair, which names the earliest archive. A fact that
/// was written before the head stays historical, whatever import it names.
#[tokio::test]
async fn the_last_written_fact_of_a_conversation_is_the_head_whatever_import_it_names() -> TestResult
{
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);
    let mut admissions = Vec::new();
    for (event_id, imported_at, text) in [
        (EARLIER, "2026-08-19T10:00:00Z", "Secret, and m-2."),
        (LATER, "2026-08-17T10:00:00Z", "Old, and m-2."),
        (EARLIEST, "2026-08-20T10:00:00Z", "Delivered late."),
    ] {
        let mut provenance: AiArchiveProvenance = serde_json::from_str(ARCHIVE_PROVENANCE)?;
        provenance.imported_at = imported_at.parse()?;
        let conversation = conversation_from_json(
            &serde_json::json!({
                "ai_conversation_id": "018f0000-0000-7000-8000-000000000403",
                "provider": "chatgpt",
                "owner": "user:018f0000-0000-7000-8000-000000000005",
                "messages": [{
                    "external_message_id": "msg-0001", "author_role": "user",
                    "parts": [{"part_kind": "text", "text": text}],
                    "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
                }],
                "content_digest": {"algorithm": "sha256", "hex": "0".repeat(64)},
                "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
            })
            .to_string(),
        )?;
        admissions.push(
            inbox
                .accept_ai_conversation(
                    id(event_id)?,
                    "ai_archive.conversation.updated.v1",
                    &provenance,
                    &conversation,
                )
                .await?,
        );
    }
    assert_eq!(
        admissions,
        [
            SourceInboxAdmission::AcceptedCurrent,
            SourceInboxAdmission::AcceptedCurrent,
            SourceInboxAdmission::AcceptedHistorical
        ]
    );
    assert_eq!(head(&database).await?.1, id(LATER)?);
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_repeated_event_is_a_duplicate_and_leaves_the_head() -> TestResult {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);
    let delivery = snapshot("2026-08-17T10:00:00Z", 'a')?;

    inbox
        .accept_social(id(EARLIER)?, CAPTURED, &delivery)
        .await?;
    inbox
        .accept_social(
            id(LATER)?,
            CAPTURED,
            &snapshot("2026-08-17T10:00:00Z", 'b')?,
        )
        .await?;
    assert_eq!(
        inbox
            .accept_social(id(EARLIER)?, CAPTURED, &delivery)
            .await?,
        SourceInboxAdmission::Duplicate
    );
    assert_eq!(
        inbox
            .accept_social(
                id(LATER)?,
                CAPTURED,
                &snapshot("2026-08-17T10:00:00Z", 'b')?
            )
            .await?,
        SourceInboxAdmission::Duplicate
    );
    assert_eq!(head(&database).await?, ("b".repeat(64), id(LATER)?));
    database.cleanup().await?;
    Ok(())
}

async fn searchable(
    database: &TestDatabase,
    term: &str,
) -> Result<usize, Box<dyn std::error::Error>> {
    let page = ratatoskr_knowledge::search_page(
        database.database.pool(),
        &ratatoskr_knowledge::SearchQuery::new(
            "user:018f0000-0000-7000-8000-000000000005".to_owned(),
            term,
            10,
            0,
        )?,
    )
    .await?;
    Ok(page.results.len())
}

/// The text of the revision a newer head supersedes stops being served, and a rebuild of the
/// search documents cannot bring it back: a source is searchable as its head (XR-021 CONTRACTS.md
/// R5-08 rule 2, the survivor sequence of a privacy deletion).
#[tokio::test]
async fn the_head_revision_is_the_only_one_that_search_serves() -> TestResult {
    let database = TestDatabase::create().await?;
    let root = TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(root.path(), 65_536);
    let inbox = SourceInbox::new(&database.database);
    let provider = ScriptedProvider::new([Ok(analysis()), Ok(analysis())]);
    let pipeline = FamilyPipeline::new(
        &database.database,
        &provider,
        &blobs,
        Duration::from_secs(1),
    );

    inbox
        .accept_social(
            id(EARLIER)?,
            CAPTURED,
            &snapshot_with_text("2026-08-17T10:00:00Z", 'a', "A useful post about zanzibar.")?,
        )
        .await?;
    pipeline.execute_social_event(&inbox, id(EARLIER)?).await?;
    assert_eq!(searchable(&database, "zanzibar").await?, 1);

    inbox
        .accept_social(
            id(LATER)?,
            CAPTURED,
            &snapshot_with_text("2026-08-17T10:00:00Z", 'b', "A useful post about quokkas.")?,
        )
        .await?;
    pipeline.execute_social_event(&inbox, id(LATER)?).await?;

    assert_eq!(
        searchable(&database, "zanzibar").await?,
        0,
        "the superseded text"
    );
    assert_eq!(searchable(&database, "quokkas").await?, 1, "the head text");
    let rows: (i64, i64, i64) = sqlx::query_as(
        "select (select count(*) from knowledge.search_documents),
                (select count(*) from knowledge.search_projection_inputs),
                (select count(*) from knowledge.source_refs)",
    )
    .fetch_one(database.database.pool())
    .await?;
    assert_eq!(
        rows,
        (1, 1, 2),
        "one document and one input for the head, both revisions kept as history"
    );
    database.cleanup().await?;
    Ok(())
}

/// An analysis that was in flight when the head moved finishes afterwards: its revision does not
/// become searchable.
#[tokio::test]
async fn a_revision_persisted_after_the_head_moved_is_not_searchable() -> TestResult {
    let database = TestDatabase::create().await?;
    let root = TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(root.path(), 65_536);
    let inbox = SourceInbox::new(&database.database);
    let provider = ScriptedProvider::new([Ok(analysis()), Ok(analysis())]);
    let pipeline = FamilyPipeline::new(
        &database.database,
        &provider,
        &blobs,
        Duration::from_secs(1),
    );

    inbox
        .accept_social(
            id(EARLIER)?,
            CAPTURED,
            &snapshot_with_text("2026-08-17T10:00:00Z", 'a', "A useful post about zanzibar.")?,
        )
        .await?;
    inbox
        .accept_social(
            id(LATER)?,
            CAPTURED,
            &snapshot_with_text("2026-08-17T10:00:00Z", 'b', "A useful post about quokkas.")?,
        )
        .await?;
    pipeline.execute_social_event(&inbox, id(LATER)?).await?;
    pipeline.execute_social_event(&inbox, id(EARLIER)?).await?;

    assert_eq!(searchable(&database, "zanzibar").await?, 0);
    assert_eq!(searchable(&database, "quokkas").await?, 1);
    database.cleanup().await?;
    Ok(())
}
