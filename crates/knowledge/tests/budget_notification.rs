//! A tenant whose model call the spend ledger refused is told once for each ceiling and window.

use std::sync::Arc;
use std::time::Duration;

use ratatoskr_event_envelope::EventEnvelope;
use ratatoskr_knowledge::test_support::recap::{fixture_source, seed_recap_run};
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    BlobStore, BudgetLedger, BudgetLimits, ChannelRecapContextPolicy, ChannelRecapOutputLanguage,
    ChannelRecapPipeline, ControlledProvider, DocumentIntake, ProviderUsage, RateLimiter,
    ScriptedProvider, SpendControls, TokenPrices, build_channel_recap_provider_request,
    prepare_channel_recap_context,
};
use ratatoskr_notification_contracts::{NotificationClass, NotificationRaised};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const FIRST_OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
const SECOND_OWNER: &str = "user:018f0000-0000-7000-8000-000000000006";
const PLENTY: u64 = 1_000_000_000;
/// A limit that is used, because [`use_the_limit`] recorded as many tokens.
const USED: u64 = 1_000_000;

fn limits(daily_tokens: u64, monthly_tokens: u64) -> BudgetLimits {
    BudgetLimits {
        daily_tokens,
        monthly_tokens,
        daily_cost_micro_usd: PLENTY,
        monthly_cost_micro_usd: PLENTY,
    }
}

async fn use_the_limit(database: &TestDatabase) -> TestResult {
    let usage = ProviderUsage {
        input_tokens: USED,
        output_tokens: 0,
    };
    BudgetLedger::new(database.database.pool().clone())
        .record_usage("scripted_fake", "fake_default_v1", usage, 0)
        .await?;
    Ok(())
}

/// A provider that no call reaches, because `limits` refuse each one.
fn refusing(database: &TestDatabase, limits: BudgetLimits) -> ControlledProvider<ScriptedProvider> {
    ControlledProvider::new(
        ScriptedProvider::new([]),
        Arc::new(RateLimiter::new(Duration::ZERO)),
        BudgetLedger::new(database.database.pool().clone()),
        SpendControls {
            limits,
            archive_limits: limits,
            prices: TokenPrices {
                input_micro_usd_per_mtoken: 0,
                output_micro_usd_per_mtoken: 0,
            },
            max_output_tokens: 16,
        },
    )
}

/// Document number `number` of `owner`, as the extractor publishes it.
fn document(owner: &str, number: u8) -> Result<EventEnvelope, serde_json::Error> {
    let id = format!("018f0000-0000-7000-8000-000000000a{number:02}");
    let digest = serde_json::json!({
        "algorithm": "sha256",
        "hex": format!("{number:02}").repeat(32),
    });
    serde_json::from_value(serde_json::json!({
        "event_id": id,
        "event_type": "content.document.extracted.v1",
        "occurred_at": "2026-08-27T06:00:00Z",
        "producer": "ratatoskr-extractor",
        "aggregate_id": format!("document:{id}"),
        "correlation_id": "operation:018f0000-0000-7000-8000-000000000b01",
        "tenant_id": owner,
        "schema_version": 1,
        "payload": {
            "document": {
                "document_id": id,
                "source_address": "document:quokka-notes",
                "content_digest": digest,
                "title": "Quokka notes",
                "blocks": [{
                    "kind": "paragraph",
                    "block_id": "018f0000-0000-7000-8000-000000000c01",
                    "text": "Quokkas crossed the island in March.",
                }],
                "provenance": [],
            },
            "document_blob": {
                "owner_service": "ratatoskr-extractor",
                "digest": digest,
                "media_type": "application/json",
                "length_bytes": 256,
            },
        },
    }))
}

/// The queued notifications as `(recipient, message)`, in order.
async fn notifications(
    database: &TestDatabase,
) -> Result<Vec<(String, String)>, Box<dyn std::error::Error>> {
    let rows: Vec<serde_json::Value> = sqlx::query_scalar(
        "select payload from knowledge.outbox
         where subject = 'evt.platform.notification.raised.v1' order by position",
    )
    .fetch_all(database.database.pool())
    .await?;
    rows.into_iter()
        .map(|row| {
            let envelope: EventEnvelope = serde_json::from_value(row)?;
            let raised = envelope.payload_as::<NotificationRaised>()?;
            assert_eq!(raised.class, NotificationClass::BudgetReached);
            assert_eq!(envelope.tenant_id, Some(raised.recipient));
            assert_eq!(
                envelope.aggregate_id.to_string(),
                format!("notification:{}", raised.notification_id.0)
            );
            Ok((
                raised.recipient.to_string(),
                raised.message.ok_or("no message")?.as_str().to_owned(),
            ))
        })
        .collect()
}

#[tokio::test]
async fn a_refused_analysis_tells_its_owner_once_for_each_ceiling() -> TestResult {
    let database = TestDatabase::create().await?;
    use_the_limit(&database).await?;
    let root = TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(root.path(), 65_536);
    let intake = DocumentIntake::new(&database.database, 4_000, Duration::from_secs(5));
    let daily = refusing(&database, limits(USED, PLENTY));
    for (owner, number) in [
        (FIRST_OWNER, 1),
        (FIRST_OWNER, 1),
        (FIRST_OWNER, 2),
        (SECOND_OWNER, 3),
    ] {
        let refused = intake
            .accept(&document(owner, number)?, &daily, &blobs)
            .await;
        assert!(refused.is_err(), "the ledger refuses the call");
    }
    let day = "The daily token limit for AI analysis is reached. New analyses wait until the next day (UTC).";
    let mut expected = vec![
        (FIRST_OWNER.to_owned(), day.to_owned()),
        (SECOND_OWNER.to_owned(), day.to_owned()),
    ];
    assert_eq!(notifications(&database).await?, expected);

    // Both windows refuse now, and the work waits for the longer one.
    let monthly = refusing(&database, limits(USED, USED));
    let refused = intake
        .accept(&document(FIRST_OWNER, 1)?, &monthly, &blobs)
        .await;
    assert!(refused.is_err(), "the ledger refuses the call");
    expected.push((
        FIRST_OWNER.to_owned(),
        "The monthly token limit for AI analysis is reached. New analyses wait until the next month (UTC)."
            .to_owned(),
    ));
    assert_eq!(notifications(&database).await?, expected);

    // The relay deletes a published row after 7 days, and a month is longer.
    sqlx::query("delete from knowledge.outbox")
        .execute(database.database.pool())
        .await?;
    let refused = intake
        .accept(&document(FIRST_OWNER, 2)?, &monthly, &blobs)
        .await;
    assert!(refused.is_err(), "the ledger refuses the call");
    assert_eq!(notifications(&database).await?, Vec::new());

    // The next window is news again.
    sqlx::query(
        "update knowledge.budget_notices set window_start = window_start - interval '1 month'
         where budget_window = 'monthly'",
    )
    .execute(database.database.pool())
    .await?;
    let refused = intake
        .accept(&document(FIRST_OWNER, 2)?, &monthly, &blobs)
        .await;
    assert!(refused.is_err(), "the ledger refuses the call");
    assert_eq!(notifications(&database).await?.len(), 1);
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_refused_channel_recap_tells_its_owner() -> TestResult {
    let database = TestDatabase::create().await?;
    use_the_limit(&database).await?;
    let root = TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(root.path(), 65_536);
    let sources = vec![fixture_source(700, 1, "budget fixture source")];
    let seeded = seed_recap_run(&database.database, sources, "en").await?;
    let policy = ChannelRecapContextPolicy {
        max_sources: 100,
        max_channels: 20,
        max_characters: 100_000,
    };
    let context = prepare_channel_recap_context(&seeded.verified, policy)?;
    let language = ChannelRecapOutputLanguage::En;
    let request = build_channel_recap_provider_request(&context, language, 2_048)?;
    let provider = refusing(&database, limits(USED, PLENTY));
    let refused = ChannelRecapPipeline::new(
        &database.database,
        &provider,
        &blobs,
        Duration::from_secs(5),
    )
    .execute(
        seeded.run_id,
        request,
        &context,
        &seeded.verified.digest_hex,
        language,
    )
    .await;
    assert!(refused.is_err(), "the ledger refuses the call");
    let raised = notifications(&database).await?;
    assert_eq!(raised.len(), 1);
    assert_eq!(raised[0].0, seeded.request.owner.to_string());
    database.cleanup().await?;
    Ok(())
}
