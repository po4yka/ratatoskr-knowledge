//! Social and archive source-delivery replay tests.

#![allow(clippy::expect_used, clippy::panic, reason = "fixture assertions")]

use ratatoskr_ai_archive_contracts::{AiArchiveProvenance, AiArchiveTombstone, AiConversation};
use ratatoskr_event_envelope::EventEnvelope;
use ratatoskr_identifiers::{
    BlobOwner, BlobRef, ContentDigest, DigestAlgorithm, DigestHex, DocumentId, MediaType, TenantRef,
};
use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::test_support::archive::conversation_from_json;
use ratatoskr_knowledge::{
    ArchiveEventAdmission, ArchiveEventConsumer, FamilyValidationError, SourceInbox,
    SourceInboxAdmission, SourceInboxError, SourceReference, archive_context,
    validate_archive_analysis,
};
use ratatoskr_social_contracts::{SocialSourceRemoved, SocialSourceSnapshot};

const CONTRACT_CONVERSATION: &str =
    include_str!("fixtures/ai_archive.conversation.added.v1/claude-added.json");
const CONTRACT_TOMBSTONE: &str =
    include_str!("fixtures/ai_archive.subject.tombstoned.v1/conversation-tombstoned.json");

const SOCIAL: &str = r#"{
  "social_source_id":"018f0000-0000-7000-8000-000000000201",
  "platform":"x", "external_post_id":"1234567890123456789",
  "owner":"user:018f0000-0000-7000-8000-000000000005",
  "captured_at":"2026-08-17T10:00:00Z", "text":"A useful post.",
  "content_digest":{"algorithm":"sha256","hex":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
  "acquisition":"official_api", "saved_authority":"authoritative_platform_state",
  "completeness":"complete", "upstream_availability":"available"
}"#;

const ARCHIVE_CONVERSATION: &str = r#"{
  "ai_conversation_id":"018f0000-0000-7000-8000-000000000403",
  "provider":"chatgpt", "owner":"user:018f0000-0000-7000-8000-000000000005",
  "messages":[{"external_message_id":"msg-0001","author_role":"user",
    "parts":[{"part_kind":"text","text":"Explain a borrow error."}],
    "parser_name":"chatgpt_export","parser_version":"2026.08.1"}],
  "content_digest":{"algorithm":"sha256","hex":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
  "parser_name":"chatgpt_export","parser_version":"2026.08.1"
}"#;

const ARCHIVE_PROVENANCE: &str = r#"{
  "ai_archive_id":"018f0000-0000-7000-8000-000000000402",
  "provider":"chatgpt", "owner":"user:018f0000-0000-7000-8000-000000000005",
  "source_export":{"owner_service":"ratatoskr-chatgpt","digest":{"algorithm":"sha256","hex":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},"media_type":"application/json","length_bytes":512},
  "imported_at":"2026-08-17T10:00:00Z", "parser_name":"chatgpt_export", "parser_version":"2026.08.1"
}"#;

async fn seed_archive_derived_state(
    database: &TestDatabase,
    owner: TenantRef,
    archive_id: &str,
    document_id: &str,
) -> Result<uuid::Uuid, Box<dyn std::error::Error>> {
    let digest = ContentDigest {
        algorithm: DigestAlgorithm::Sha256,
        hex: DigestHex::parse("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")?,
    };
    let source = database
        .database
        .register_source(&SourceReference {
            tenant: owner,
            owner_context: "ratatoskr-knowledge".to_owned(),
            ai_archive_id: archive_id.to_owned(),
            document_id: DocumentId::parse(document_id)?,
            content_digest: digest.clone(),
            source_blob: BlobRef {
                owner_service: BlobOwner::parse("ratatoskr-knowledge")?,
                digest,
                media_type: MediaType::parse("application/json")?,
                length_bytes: 512,
            },
        })
        .await?;
    let run_id = uuid::Uuid::now_v7();
    sqlx::query(
        "insert into knowledge.analysis_runs
             (run_id, source_ref_id, contract_version, prompt_version,
              context_builder_version, model_policy, state)
         values ($1, $2, 'archive.v1', 'archive.prompt', 'archive.context',
                 'archive.model', 'completed')",
    )
    .bind(run_id)
    .bind(source.id)
    .execute(database.database.pool())
    .await?;
    let output_id = uuid::Uuid::now_v7();
    sqlx::query(
        "insert into knowledge.analysis_outputs
             (output_id, run_id, result, raw_response, document, accepted)
         values ($1, $2, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, true)",
    )
    .bind(output_id)
    .bind(run_id)
    .execute(database.database.pool())
    .await?;
    let document_uuid = uuid::Uuid::parse_str(document_id)?;
    sqlx::query(
        "insert into knowledge.search_projection_inputs
             (source_ref_id, latest_output_id, tenant_ref, owner_context,
              document_id, title, lead, body, updated_at)
         values ($1, $2, $3, 'ratatoskr-knowledge', $4,
                 'Synthetic title', 'Synthetic lead', 'Synthetic body', now())",
    )
    .bind(source.id)
    .bind(output_id)
    .bind(owner.to_string())
    .bind(document_uuid)
    .execute(database.database.pool())
    .await?;
    sqlx::query(
        "insert into knowledge.search_documents
             (search_document_id, source_ref_id, latest_output_id, tenant_ref,
              owner_context, document_id, title, lead, body, updated_at)
         values ($1, $2, $3, $4, 'ratatoskr-knowledge', $5,
                 'Synthetic title', 'Synthetic lead', 'Synthetic body', now())",
    )
    .bind(uuid::Uuid::now_v7())
    .bind(source.id)
    .bind(output_id)
    .bind(owner.to_string())
    .bind(document_uuid)
    .execute(database.database.pool())
    .await?;
    sqlx::query(
        "insert into knowledge.embedding_chunks
             (embedding_chunk_id, source_ref_id, output_id, tenant_ref, owner_context,
              document_id, ordinal, chunk_text, chunk_digest_hex, chunking_version,
              provider, model, dimensions, prompt_version, embedding)
         values ($1, $2, $3, $4, 'ratatoskr-knowledge', $5, 0, 'Synthetic chunk',
                 $6, 'archive.chunking', 'synthetic', 'synthetic-embedding', 1536,
                 'archive.embedding', $7)",
    )
    .bind(uuid::Uuid::now_v7())
    .bind(source.id)
    .bind(output_id)
    .bind(owner.to_string())
    .bind(document_uuid)
    .bind("1".repeat(64))
    .bind(pgvector::Vector::from(vec![0.0_f32; 1_536]))
    .execute(database.database.pool())
    .await?;
    Ok(source.id)
}

#[test]
fn archive_analysis_rejects_a_decision_citing_an_absent_message()
-> Result<(), Box<dyn std::error::Error>> {
    let conversation: ratatoskr_ai_archive_contracts::AiConversation =
        serde_json::from_str(ARCHIVE_CONVERSATION)?;
    let response = serde_json::json!({
        "summary": "A short answer was requested.", "summary_message_ids": ["msg-0001"],
        "decisions": [{"text": "Use a concise explanation.", "message_id": "absent"}]
    });
    assert_eq!(
        validate_archive_analysis(&response, &archive_context(&conversation)),
        Err(FamilyValidationError::Citation)
    );
    Ok(())
}

#[tokio::test]
async fn social_delivery_is_idempotent_and_a_delayed_fact_cannot_regress_the_head()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);
    let social: ratatoskr_social_contracts::SocialSourceSnapshot = serde_json::from_str(SOCIAL)?;
    let event_id = uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000801")?;
    assert_eq!(
        inbox
            .accept_social(event_id, "social.source.captured.v1", &social)
            .await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    assert_eq!(
        inbox
            .accept_social(event_id, "social.source.captured.v1", &social)
            .await?,
        SourceInboxAdmission::Duplicate
    );
    let mut delayed = social.clone();
    delayed.captured_at = "2026-08-16T10:00:00Z".parse()?;
    delayed.content_digest.hex =
        DigestHex::parse("1111111111111111111111111111111111111111111111111111111111111111")?;
    assert_eq!(
        inbox
            .accept_social(
                uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000802")?,
                "social.source.updated.v1",
                &delayed,
            )
            .await?,
        SourceInboxAdmission::AcceptedHistorical
    );
    let receipts: i64 = sqlx::query_scalar("select count(*) from knowledge.source_analysis_inbox")
        .fetch_one(database.database.pool())
        .await?;
    assert_eq!(receipts, 2);
    let head_digest: String = sqlx::query_scalar(
        "select content_digest_hex from knowledge.source_analysis_heads where family = 'social'",
    )
    .fetch_one(database.database.pool())
    .await?;
    assert_eq!(head_digest, social.content_digest.hex.as_str());
    database.cleanup().await?;
    Ok(())
}

/// The conversation of [`ARCHIVE_CONVERSATION`] with the content digest the contract computes for
/// its messages, which is the only digest a producer may publish.
fn valid_conversation() -> Result<AiConversation, Box<dyn std::error::Error>> {
    conversation_from_json(ARCHIVE_CONVERSATION)
}

/// XR-021 CONTRACTS.md S07: a conversation whose messages changed after its digest was computed
/// is corruption, not change, and must not become a source head.
#[tokio::test]
async fn tampered_conversation_digest_is_rejected() -> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);
    let provenance: AiArchiveProvenance = serde_json::from_str(ARCHIVE_PROVENANCE)?;
    let valid = valid_conversation()?;
    let mut edited = serde_json::to_value(&valid)?;
    edited["messages"][0]["parts"][0]["text"] = serde_json::json!("Explain a different error.");
    let tampered: AiConversation = serde_json::from_value(edited)?;
    assert_eq!(tampered.content_digest, valid.content_digest);

    let tampered_event = uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000821")?;
    let admission = inbox
        .accept_ai_conversation(
            tampered_event,
            "ai_archive.conversation.updated.v1",
            &provenance,
            &tampered,
        )
        .await;
    assert!(
        matches!(admission, Err(SourceInboxError::InvalidArchiveFact)),
        "a stale content digest must be refused: {admission:?}"
    );
    let rows: i64 = sqlx::query_scalar("select count(*) from knowledge.source_analysis_inbox")
        .fetch_one(database.database.pool())
        .await?;
    let heads: i64 = sqlx::query_scalar("select count(*) from knowledge.source_analysis_heads")
        .fetch_one(database.database.pool())
        .await?;
    assert_eq!((rows, heads), (0, 0));

    assert_eq!(
        inbox
            .accept_ai_conversation(
                uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000822")?,
                "ai_archive.conversation.added.v1",
                &provenance,
                &valid,
            )
            .await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    database.cleanup().await?;
    Ok(())
}

const SOCIAL_SOURCE: &str = "018f0000-0000-7000-8000-000000000201";
const SOCIAL_OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";

fn removal(
    owner: &str,
    removed_at: &str,
) -> Result<SocialSourceRemoved, Box<dyn std::error::Error>> {
    Ok(serde_json::from_value(serde_json::json!({
        "social_source_id": SOCIAL_SOURCE,
        "owner": owner,
        "reason": "user_requested",
        "removed_at": removed_at,
    }))?)
}

fn captured_at(captured_at: &str) -> Result<SocialSourceSnapshot, Box<dyn std::error::Error>> {
    let mut snapshot: SocialSourceSnapshot = serde_json::from_str(SOCIAL)?;
    snapshot.captured_at = captured_at.parse()?;
    Ok(snapshot)
}

async fn count(database: &TestDatabase, sql: &'static str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(sql)
        .fetch_one(database.database.pool())
        .await
}

/// The derived rows of `removed` are gone and those of `kept` are untouched.
async fn assert_derived_state_removed(
    database: &TestDatabase,
    removed: uuid::Uuid,
    kept: uuid::Uuid,
) -> Result<(), sqlx::Error> {
    for table in ["source_refs", "search_documents", "embedding_chunks"] {
        let sql = format!("select count(*) from knowledge.{table} where source_ref_id = $1");
        // The SQL text is fixed text plus a table name or value that the test chose; no runtime input.
        let gone: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(removed)
            .fetch_one(database.database.pool())
            .await?;
        // The SQL text is fixed text plus a table name or value that the test chose; no runtime input.
        let remaining: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(kept)
            .fetch_one(database.database.pool())
            .await?;
        assert_eq!((gone, remaining), (0, 1), "derived state in {table}");
    }
    Ok(())
}

/// XR-021 CONTRACTS.md S09: a removal deletes the derived state of its source in one transaction
/// and orders itself against redelivered captures.
#[tokio::test]
async fn social_removal_deletes_derived_state_and_blocks_older_captures()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);
    let owner: TenantRef = SOCIAL_OWNER.parse()?;
    let captured_event = uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000831")?;
    let older = captured_at("2026-08-17T10:00:00Z")?;
    assert_eq!(
        inbox
            .accept_social(captured_event, "social.source.captured.v1", &older)
            .await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    assert!(inbox.is_current_head(captured_event).await?);
    let derived = seed_archive_derived_state(&database, owner, "", SOCIAL_SOURCE).await?;
    let sibling =
        seed_archive_derived_state(&database, owner, "", "018f0000-0000-7000-8000-000000000299")
            .await?;

    let removal_event = uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000832")?;
    assert_eq!(
        inbox
            .accept_social_removed(
                removal_event,
                &removal(SOCIAL_OWNER, "2026-08-18T10:00:00Z")?
            )
            .await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    assert_eq!(
        count(
            &database,
            "select count(*) from knowledge.source_analysis_heads"
        )
        .await?,
        0,
        "the source head is removed"
    );
    assert_eq!(
        count(
            &database,
            "select count(*) from knowledge.source_analysis_inbox where family = 'social'"
        )
        .await?,
        0,
        "the stored snapshots are removed"
    );
    assert_derived_state_removed(&database, derived, sibling).await?;
    assert_eq!(
        count(
            &database,
            "select count(*) from knowledge.social_tombstones"
        )
        .await?,
        1
    );
    assert_eq!(
        inbox
            .accept_social_removed(
                removal_event,
                &removal(SOCIAL_OWNER, "2026-08-18T10:00:00Z")?
            )
            .await?,
        SourceInboxAdmission::Duplicate
    );

    // The older capture is redelivered after the removal: it is kept as a receipt and not a head.
    assert_eq!(
        inbox
            .accept_social(captured_event, "social.source.captured.v1", &older)
            .await?,
        SourceInboxAdmission::Tombstoned
    );
    assert!(!inbox.is_current_head(captured_event).await?);
    assert_eq!(
        count(
            &database,
            "select count(*) from knowledge.source_analysis_heads"
        )
        .await?,
        0
    );

    // A capture made after the removal is a new capture of the source and is admitted.
    // Its event id was minted at that time: 2026-08-19T10:00:00Z.
    let later_event = uuid::Uuid::parse_str("01a01976-a100-7000-8000-000000000833")?;
    assert_eq!(
        inbox
            .accept_social(
                later_event,
                "social.source.captured.v1",
                &captured_at("2026-08-19T10:00:00Z")?,
            )
            .await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    assert!(inbox.is_current_head(later_event).await?);
    assert!(!inbox.is_current_head(captured_event).await?);
    database.cleanup().await?;
    Ok(())
}

/// A removal that arrives before any capture still orders against later deliveries, and it only
/// concerns the tenant it names.
#[tokio::test]
async fn social_tombstone_orders_deliveries_per_tenant() -> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);
    assert_eq!(
        inbox
            .accept_social_removed(
                uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000841")?,
                &removal(SOCIAL_OWNER, "2026-08-18T10:00:00Z")?,
            )
            .await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    assert_eq!(
        inbox
            .accept_social(
                uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000842")?,
                "social.source.captured.v1",
                &captured_at("2026-08-17T10:00:00Z")?,
            )
            .await?,
        SourceInboxAdmission::Tombstoned
    );
    let mut other_tenant = captured_at("2026-08-17T10:00:00Z")?;
    other_tenant.owner = "user:018f0000-0000-7000-8000-000000000006".parse()?;
    assert_eq!(
        inbox
            .accept_social(
                uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000843")?,
                "social.source.captured.v1",
                &other_tenant,
            )
            .await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn archive_conversation_redelivery_creates_one_receipt()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);
    let conversation = valid_conversation()?;
    let provenance: AiArchiveProvenance = serde_json::from_str(ARCHIVE_PROVENANCE)?;
    let event_id = uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000803")?;
    assert_eq!(
        inbox
            .accept_ai_conversation(
                event_id,
                "ai_archive.conversation.added.v1",
                &provenance,
                &conversation,
            )
            .await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    assert_eq!(
        inbox
            .accept_ai_conversation(
                event_id,
                "ai_archive.conversation.added.v1",
                &provenance,
                &conversation,
            )
            .await?,
        SourceInboxAdmission::Duplicate
    );
    database.cleanup().await?;
    Ok(())
}

/// Contract fixtures must survive an event-envelope round trip, and an authoritative tombstone
/// must suppress a later out-of-order conversation revision.
#[tokio::test]
async fn archive_contract_events_are_admitted_and_tombstones_suppress_replay()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let consumer = ArchiveEventConsumer::new(&database.database);
    let conversation = envelope(
        "ai_archive.conversation.added.v1",
        uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000811")?,
        &serde_json::from_str(CONTRACT_CONVERSATION)?,
    )?;
    assert_eq!(
        consumer
            .accept(&conversation)
            .await
            .map_err(|error| format!("conversation admission: {error:?}"))?,
        ArchiveEventAdmission::Conversation(SourceInboxAdmission::AcceptedCurrent)
    );
    let tombstone = envelope(
        "ai_archive.subject.tombstoned.v1",
        uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000812")?,
        &serde_json::from_str(CONTRACT_TOMBSTONE)?,
    )?;
    assert_eq!(
        consumer
            .accept(&tombstone)
            .await
            .map_err(|error| format!("tombstone admission: {error:?}"))?,
        ArchiveEventAdmission::Tombstone
    );
    assert_eq!(
        consumer
            .accept(&conversation)
            .await
            .map_err(|error| format!("stale replay admission: {error:?}"))?,
        ArchiveEventAdmission::Conversation(SourceInboxAdmission::Tombstoned)
    );
    let heads: i64 = sqlx::query_scalar(
        "select count(*) from knowledge.source_analysis_heads where family = 'ai_archive'",
    )
    .fetch_one(database.database.pool())
    .await
    .map_err(|error| format!("head check: {error:?}"))?;
    assert_eq!(heads, 0);
    let tombstones: i64 =
        sqlx::query_scalar("select count(*) from knowledge.ai_archive_tombstones")
            .fetch_one(database.database.pool())
            .await
            .map_err(|error| format!("tombstone check: {error:?}"))?;
    assert_eq!(tombstones, 1);
    database
        .cleanup()
        .await
        .map_err(|error| format!("database cleanup: {error:?}"))?;
    Ok(())
}

fn envelope(
    event_type: &str,
    event_id: uuid::Uuid,
    payload: &serde_json::Value,
) -> Result<EventEnvelope, serde_json::Error> {
    serde_json::from_value(serde_json::json!({
        "event_id": event_id,
        "event_type": event_type,
        "occurred_at": "2026-08-27T06:00:00Z",
        "producer": "ratatoskr-claude",
        "aggregate_id": "ai-archive:018f0000-0000-7000-8000-000000000402",
        "correlation_id": "operation:018f0000-0000-7000-8000-000000000813",
        "tenant_id": "user:018f0000-0000-7000-8000-000000000005",
        "schema_version": 1,
        "payload": payload
    }))
}

/// An authoritative archive tombstone is a distinct, idempotent inbox receipt that atomically
/// removes only the derived source revisions carrying that archive provenance.
#[tokio::test]
async fn archive_tombstone_is_deduplicated_and_scoped() -> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);
    let owner: TenantRef = "user:018f0000-0000-7000-8000-000000000005".parse()?;
    let digest = ContentDigest {
        algorithm: DigestAlgorithm::Sha256,
        hex: DigestHex::parse("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")?,
    };
    let archived = database
        .database
        .register_source(&SourceReference {
            tenant: owner,
            owner_context: "ratatoskr-knowledge".to_owned(),
            ai_archive_id: "018f0000-0000-7000-8000-000000000402".to_owned(),
            document_id: DocumentId::parse("018f0000-0000-7000-8000-000000000403")?,
            content_digest: digest.clone(),
            source_blob: BlobRef {
                owner_service: BlobOwner::parse("ratatoskr-knowledge")?,
                digest: digest.clone(),
                media_type: MediaType::parse("application/json")?,
                length_bytes: 512,
            },
        })
        .await?;
    let retained = database
        .database
        .register_source(&SourceReference {
            tenant: owner,
            owner_context: "ratatoskr-knowledge".to_owned(),
            ai_archive_id: "018f0000-0000-7000-8000-000000000499".to_owned(),
            document_id: DocumentId::new_v7(),
            content_digest: digest.clone(),
            source_blob: BlobRef {
                owner_service: BlobOwner::parse("ratatoskr-knowledge")?,
                digest: digest.clone(),
                media_type: MediaType::parse("application/json")?,
                length_bytes: 512,
            },
        })
        .await?;
    let tombstone: AiArchiveTombstone = serde_json::from_str(
        r#"{
          "ai_archive_id":"018f0000-0000-7000-8000-000000000402",
          "provider":"chatgpt",
          "owner":"user:018f0000-0000-7000-8000-000000000005",
          "subject":{"subject_kind":"archive"},
          "reason":"provider_deletion_event",
          "evidence_ref":{"owner_service":"ratatoskr-chatgpt","digest":{"algorithm":"sha256","hex":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},"media_type":"application/json","length_bytes":512},
          "observed_at":"2026-08-27T06:00:00Z"
        }"#,
    )?;
    let event_id = uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000804")?;

    assert_eq!(
        inbox
            .accept_ai_tombstone(event_id, "ai_archive.subject.tombstoned.v1", &tombstone)
            .await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    let removed: i64 =
        sqlx::query_scalar("select count(*) from knowledge.source_refs where source_ref_id = $1")
            .bind(archived.id)
            .fetch_one(database.database.pool())
            .await?;
    let still_present: i64 =
        sqlx::query_scalar("select count(*) from knowledge.source_refs where source_ref_id = $1")
            .bind(retained.id)
            .fetch_one(database.database.pool())
            .await?;
    assert_eq!(removed, 0);
    assert_eq!(still_present, 1);
    assert_eq!(
        inbox
            .accept_ai_tombstone(event_id, "ai_archive.subject.tombstoned.v1", &tombstone)
            .await?,
        SourceInboxAdmission::Duplicate
    );
    let receipt: (String, String) = sqlx::query_as(
        "select tenant_ref, source_id from knowledge.source_analysis_inbox where event_id = $1",
    )
    .bind(event_id)
    .fetch_one(database.database.pool())
    .await?;
    assert_eq!(
        receipt,
        (
            "user:018f0000-0000-7000-8000-000000000005".to_owned(),
            "018f0000-0000-7000-8000-000000000402".to_owned(),
        )
    );
    database.cleanup().await?;
    Ok(())
}

/// The additive owner-requested authority token reaches the same complete, tenant-scoped
/// deletion transaction and remains replay-safe.
#[tokio::test]
async fn user_requested_archive_tombstone_is_deduplicated_and_scoped()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);
    let owner: TenantRef = "user:018f0000-0000-7000-8000-000000000005".parse()?;
    let target = seed_archive_derived_state(
        &database,
        owner,
        "018f0000-0000-7000-8000-000000000402",
        "018f0000-0000-7000-8000-000000000403",
    )
    .await?;
    let sibling = seed_archive_derived_state(
        &database,
        owner,
        "018f0000-0000-7000-8000-000000000499",
        "018f0000-0000-7000-8000-000000000404",
    )
    .await?;
    let parsed = serde_json::from_str::<AiArchiveTombstone>(
        r#"{
          "ai_archive_id":"018f0000-0000-7000-8000-000000000402",
          "provider":"chatgpt",
          "owner":"user:018f0000-0000-7000-8000-000000000005",
          "subject":{"subject_kind":"conversation","ai_conversation_id":"018f0000-0000-7000-8000-000000000403"},
          "reason":"user_requested",
          "evidence_ref":{"owner_service":"ratatoskr-chatgpt","digest":{"algorithm":"sha256","hex":"abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"},"media_type":"application/json","length_bytes":256},
          "observed_at":"2026-08-27T07:00:00Z"
        }"#,
    );
    assert!(
        parsed.is_ok(),
        "the consumer contract must accept user_requested: {parsed:?}"
    );
    let tombstone = parsed.expect("the preceding assertion proves the tombstone parsed");
    let event_id = uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000805")?;

    assert_eq!(
        inbox
            .accept_ai_tombstone(event_id, "ai_archive.subject.tombstoned.v1", &tombstone)
            .await?,
        SourceInboxAdmission::AcceptedCurrent
    );
    assert_eq!(
        inbox
            .accept_ai_tombstone(event_id, "ai_archive.subject.tombstoned.v1", &tombstone)
            .await?,
        SourceInboxAdmission::Duplicate
    );

    for table in [
        "source_refs",
        "analysis_runs",
        "search_projection_inputs",
        "search_documents",
        "embedding_chunks",
    ] {
        // The SQL text is fixed text plus a table name or value that the test chose; no runtime input.
        let target_count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select count(*) from knowledge.{table} where source_ref_id = $1"
        )))
        .bind(target)
        .fetch_one(database.database.pool())
        .await?;
        // The SQL text is fixed text plus a table name or value that the test chose; no runtime input.
        let sibling_count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select count(*) from knowledge.{table} where source_ref_id = $1"
        )))
        .bind(sibling)
        .fetch_one(database.database.pool())
        .await?;
        assert_eq!(target_count, 0, "target rows remain in {table}");
        assert_eq!(sibling_count, 1, "sibling rows were removed from {table}");
    }
    let target_outputs: i64 = sqlx::query_scalar(
        "select count(*) from knowledge.analysis_outputs o
         join knowledge.analysis_runs r on r.run_id = o.run_id
         where r.source_ref_id = $1",
    )
    .bind(target)
    .fetch_one(database.database.pool())
    .await?;
    let sibling_outputs: i64 = sqlx::query_scalar(
        "select count(*) from knowledge.analysis_outputs o
         join knowledge.analysis_runs r on r.run_id = o.run_id
         where r.source_ref_id = $1",
    )
    .bind(sibling)
    .fetch_one(database.database.pool())
    .await?;
    assert_eq!(target_outputs, 0, "target analysis output remains");
    assert_eq!(sibling_outputs, 1, "sibling analysis output was removed");
    let deletion_records: i64 = sqlx::query_scalar(
        "select count(*) from knowledge.deletion_records
         where tenant_ref = $1 and source_document_id = $2",
    )
    .bind(owner.to_string())
    .bind("018f0000-0000-7000-8000-000000000403")
    .fetch_one(database.database.pool())
    .await?;
    assert_eq!(deletion_records, 1);

    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn user_requested_tombstone_refuses_a_cross_tenant_subject()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);
    let actual_owner: TenantRef = "user:018f0000-0000-7000-8000-000000000005".parse()?;
    let source_id = seed_archive_derived_state(
        &database,
        actual_owner,
        "018f0000-0000-7000-8000-000000000402",
        "018f0000-0000-7000-8000-000000000403",
    )
    .await?;
    let tombstone: AiArchiveTombstone = serde_json::from_str(
        r#"{
          "ai_archive_id":"018f0000-0000-7000-8000-000000000402",
          "provider":"chatgpt",
          "owner":"user:018f0000-0000-7000-8000-000000000006",
          "subject":{"subject_kind":"conversation","ai_conversation_id":"018f0000-0000-7000-8000-000000000403"},
          "reason":"user_requested",
          "evidence_ref":{"owner_service":"ratatoskr-chatgpt","digest":{"algorithm":"sha256","hex":"abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"},"media_type":"application/json","length_bytes":256},
          "observed_at":"2026-08-27T07:00:00Z"
        }"#,
    )?;
    let event_id = uuid::Uuid::parse_str("018f0000-0000-7000-8000-000000000806")?;

    let admission = inbox
        .accept_ai_tombstone(event_id, "ai_archive.subject.tombstoned.v1", &tombstone)
        .await;
    assert!(
        matches!(admission, Err(SourceInboxError::ForeignSubject)),
        "a known subject owned only by another tenant must be refused: {admission:?}"
    );
    let source_count: i64 =
        sqlx::query_scalar("select count(*) from knowledge.source_refs where source_ref_id = $1")
            .bind(source_id)
            .fetch_one(database.database.pool())
            .await?;
    let receipt_count: i64 = sqlx::query_scalar(
        "select count(*) from knowledge.source_analysis_inbox where event_id = $1",
    )
    .bind(event_id)
    .fetch_one(database.database.pool())
    .await?;
    let deletion_count: i64 = sqlx::query_scalar("select count(*) from knowledge.deletion_records")
        .fetch_one(database.database.pool())
        .await?;
    assert_eq!((source_count, receipt_count, deletion_count), (1, 0, 0));

    database.cleanup().await?;
    Ok(())
}
