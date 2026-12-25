//! Which claimed deliveries stay, and which are deleted after the streams forgot them.

use std::time::Duration;

use ratatoskr_ai_archive_contracts::AiArchiveTombstone;
use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::{SourceInbox, SourceInboxAdmission};
use ratatoskr_social_contracts::SocialSourceSnapshot;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const CAPTURED: &str = "social.source.captured.v1";
const TOMBSTONED: &str = "ai_archive.subject.tombstoned.v1";

fn snapshot(captured_at: &str) -> Result<SocialSourceSnapshot, serde_json::Error> {
    serde_json::from_value(serde_json::json!({
        "social_source_id": "018f0000-0000-7000-8000-000000000201",
        "platform": "x",
        "external_post_id": "1234567890123456789",
        "owner": "user:018f0000-0000-7000-8000-000000000005",
        "captured_at": captured_at,
        "text": "A useful post.",
        "content_digest": {"algorithm": "sha256", "hex": "a".repeat(64)},
        "acquisition": "official_api",
        "saved_authority": "authoritative_platform_state",
        "completeness": "complete",
        "upstream_availability": "available",
    }))
}

fn tombstone(subject: &serde_json::Value) -> Result<AiArchiveTombstone, serde_json::Error> {
    serde_json::from_value(serde_json::json!({
        "ai_archive_id": "018f0000-0000-7000-8000-000000000402",
        "provider": "chatgpt",
        "owner": "user:018f0000-0000-7000-8000-000000000005",
        "subject": subject,
        "reason": "provider_deletion_event",
        "evidence_ref": {
            "owner_service": "ratatoskr-chatgpt",
            "digest": {"algorithm": "sha256", "hex": "a".repeat(64)},
            "media_type": "application/json",
            "length_bytes": 512,
        },
        "observed_at": "2026-08-27T06:00:00Z",
    }))
}

fn conversation() -> serde_json::Value {
    serde_json::json!({
        "subject_kind": "conversation",
        "ai_conversation_id": "018f0000-0000-7000-8000-000000000403",
    })
}

async fn receipts(database: &TestDatabase) -> Result<Vec<Uuid>, sqlx::Error> {
    sqlx::query_scalar(
        "select event_id from knowledge.source_analysis_inbox
         union all select event_id from knowledge.ai_archive_object_inbox order by 1",
    )
    .fetch_all(database.database.pool())
    .await
}

/// The producer sends a tombstone again until it sees the acknowledgement, so the first one can
/// come back after a second one was applied.
#[tokio::test]
async fn a_repeated_tombstone_is_a_duplicate_after_a_later_one() -> TestResult {
    let database = TestDatabase::create().await?;
    let inbox = SourceInbox::new(&database.database);
    let subjects = [
        conversation(),
        conversation(),
        serde_json::json!({"subject_kind": "archive"}),
    ];
    let mut events = Vec::new();
    for subject in &subjects {
        let event = Uuid::now_v7();
        assert_eq!(
            inbox
                .accept_ai_tombstone(event, TOMBSTONED, &tombstone(subject)?)
                .await?,
            SourceInboxAdmission::AcceptedCurrent
        );
        events.push(event);
    }
    for (event, subject) in events.iter().zip(&subjects) {
        assert_eq!(
            inbox
                .accept_ai_tombstone(*event, TOMBSTONED, &tombstone(subject)?)
                .await?,
            SourceInboxAdmission::Duplicate
        );
    }
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn only_old_deliveries_that_nothing_needs_are_deleted() -> TestResult {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let inbox = SourceInbox::new(&database.database);
    let mut events = Vec::new();
    for (captured_at, admission) in [
        (
            "2026-08-17T10:00:00Z",
            SourceInboxAdmission::AcceptedCurrent,
        ),
        (
            "2026-08-18T10:00:00Z",
            SourceInboxAdmission::AcceptedCurrent,
        ),
    ] {
        let event = Uuid::now_v7();
        let accepted = inbox
            .accept_social(event, CAPTURED, &snapshot(captured_at)?)
            .await?;
        assert_eq!(accepted, admission);
        events.push(event);
    }
    let [replaced, head] = events[..] else {
        return Err("two deliveries".into());
    };
    let removal = Uuid::now_v7();
    inbox
        .accept_ai_tombstone(removal, TOMBSTONED, &tombstone(&conversation())?)
        .await?;
    let object = Uuid::now_v7();
    sqlx::query(
        "insert into knowledge.ai_archive_object_inbox
             (event_id, subject, tenant_ref, archive_id, object_kind, object_id, observed_at,
              payload)
         values ($1, 'ai_archive.artifact.added.v1', 'user:a', 'archive', 'artifact', 'object',
                 now(), '{}'::jsonb)",
    )
    .bind(object)
    .execute(pool)
    .await?;

    let week = Duration::from_hours(8 * 24);
    assert_eq!(inbox.delete_old(week, 10).await?, 0, "all are new");
    assert_eq!(receipts(&database).await?.len(), 4);
    sqlx::query(
        "update knowledge.source_analysis_inbox set accepted_at = now() - interval '9 days'",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "update knowledge.ai_archive_object_inbox set accepted_at = now() - interval '9 days'",
    )
    .execute(pool)
    .await?;
    // The analysis of the replaced one waits for a budget, and still sees to the current revision.
    sqlx::query(
        "insert into knowledge.deferred_deliveries
             (event_id, family, tenant_ref, source_id, envelope, reason, work, next_attempt_at)
         values ($1, 'social', 'user:a', 'post', ''::bytea, 'budget', 'new', now())",
    )
    .bind(replaced)
    .execute(pool)
    .await?;
    assert_eq!(inbox.delete_old(week, 10).await?, 1);
    assert_eq!(receipts(&database).await?, [replaced, head, removal]);
    sqlx::query("delete from knowledge.deferred_deliveries")
        .execute(pool)
        .await?;
    assert_eq!(inbox.delete_old(week, 10).await?, 1);
    assert_eq!(receipts(&database).await?, [head, removal]);

    // A message that comes back after its row is gone is older than the head and changes nothing.
    assert_eq!(
        inbox
            .accept_social(replaced, CAPTURED, &snapshot("2026-08-17T10:00:00Z")?)
            .await?,
        SourceInboxAdmission::AcceptedHistorical
    );
    assert!(inbox.is_current_head(head).await?);
    database.cleanup().await?;
    Ok(())
}
