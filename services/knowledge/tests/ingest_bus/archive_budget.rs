//! Archive work and new work have separate spend limits: neither waits for the other one.

use std::sync::Arc;
use std::time::Duration;

use ratatoskr_knowledge::{
    BudgetLedger, BudgetLimits, ControlledProvider, ProviderUsage, RateLimiter, SpendControls,
    TokenPrices,
};
use ratatoskr_knowledge_service::IngestFamily;
use ratatoskr_notification_contracts::NotificationRaised;

use crate::fixtures::{
    ARCHIVE_ANALYSIS, ARTICLE_ANALYSIS, CAPTURED, CONTRACT_CONVERSATION, CONVERSATION_ADDED,
    EVENT_A, EVENT_B, EVENT_C, EVENT_D, OWNER, RoutedProvider, SOCIAL_ANALYSIS, envelope,
    extracted_document, presented_conversation, routed_provider, social_payload,
};
use crate::harness::{BROKER, Harness};
use crate::ingest_support::{TestResult, eventually};

const PLENTY: u64 = 1_000_000_000;
/// A limit that is used, because [`use_limits`] recorded as many tokens for both kinds of work.
const USED: u64 = 1_000_000;
const OPERATION: &str = "018f0000-0000-7000-8000-000000000d01";
const ARCHIVE_ID: &str = "018f0000-0000-7000-8000-000000000402";
const SYNCED: &str = "018f0000-0000-7000-8000-000000000e01";

async fn use_limits(harness: &Harness) -> TestResult {
    let ledger = BudgetLedger::new(harness.database.database.pool().clone());
    let usage = ProviderUsage {
        input_tokens: USED,
        output_tokens: 0,
    };
    for ledger in [ledger.clone(), ledger.for_archives()] {
        ledger
            .record_usage("scripted_fake", "earlier", usage, 0)
            .await?;
    }
    Ok(())
}

/// A provider that answers every family, behind the given daily token limits.
fn provider(
    harness: &Harness,
    new_tokens: u64,
    archive_tokens: u64,
) -> Arc<ControlledProvider<RoutedProvider>> {
    let daily = |daily_tokens| BudgetLimits {
        daily_tokens,
        monthly_tokens: PLENTY,
        daily_cost_micro_usd: PLENTY,
        monthly_cost_micro_usd: PLENTY,
    };
    Arc::new(ControlledProvider::new(
        routed_provider(&[
            ("archive_prompt_v1", ARCHIVE_ANALYSIS),
            ("article_prompt_v1", ARTICLE_ANALYSIS),
            ("social_prompt_v1", SOCIAL_ANALYSIS),
        ]),
        Arc::new(RateLimiter::new(Duration::ZERO)),
        BudgetLedger::new(harness.database.database.pool().clone()),
        SpendControls {
            limits: daily(new_tokens),
            archive_limits: daily(archive_tokens),
            prices: TokenPrices {
                input_micro_usd_per_mtoken: 0,
                output_micro_usd_per_mtoken: 0,
            },
            max_output_tokens: 16,
        },
    ))
}

async fn publish(
    harness: &Harness,
    event_id: &str,
    event_type: &str,
    producer: &str,
    payload: &serde_json::Value,
) -> TestResult {
    let bytes = envelope(event_id, event_type, producer, Some(OWNER), payload);
    harness
        .publish(&format!("evt.{event_type}"), event_id, bytes)
        .await
}

/// A conversation of an import and a post of a synchronization.
async fn publish_archives(harness: &Harness) -> TestResult {
    let conversation = serde_json::from_str(CONTRACT_CONVERSATION)?;
    publish(
        harness,
        EVENT_A,
        CONVERSATION_ADDED,
        "ratatoskr-chatgpt",
        &conversation,
    )
    .await?;
    let post = social_payload("2026-08-17T10:00:00Z")?;
    publish(harness, EVENT_B, CAPTURED, "ratatoskr-x", &post).await
}

/// A document, and the post of a link that a user sent and waits for.
async fn publish_new_work(harness: &Harness) -> TestResult {
    let document = extracted_document()?;
    publish(
        harness,
        EVENT_C,
        "content.document.extracted.v1",
        "ratatoskr-extractor",
        &document,
    )
    .await?;
    let mut post = social_payload("2026-08-17T11:00:00Z")?;
    let source = post
        .pointer_mut("/source")
        .and_then(serde_json::Value::as_object_mut)
        .ok_or("no source")?;
    source.insert("social_source_id".to_owned(), SYNCED.into());
    source.insert("acquisition".to_owned(), "sent_link".into());
    source.insert("saved_authority".to_owned(), "explicit_user_capture".into());
    post.as_object_mut()
        .ok_or("no object")?
        .insert("operation_id".to_owned(), OPERATION.into());
    publish(harness, EVENT_D, CAPTURED, "ratatoskr-x", &post).await
}

async fn strings(
    harness: &Harness,
    sql: &'static str,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    Ok(sqlx::query_scalar(sql)
        .fetch_all(harness.database.database.pool())
        .await?)
}

const WAITING: &str = "select work || ':' || family from knowledge.deferred_deliveries order by 1";
const CHARGED: &str =
    "select purpose from knowledge.provider_usage where model <> 'earlier' order by 1";

async fn budget_messages(harness: &Harness) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let facts = harness
        .facts_on("evt.platform.notification.raised.v1")
        .await?;
    let mut messages = Vec::new();
    for (envelope, _) in facts {
        let raised = envelope.payload_as::<NotificationRaised>()?;
        messages.extend(raised.message.map(|message| message.as_str().to_owned()));
    }
    Ok(messages)
}

#[tokio::test]
async fn new_work_is_analysed_while_the_archive_limit_is_used() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    use_limits(&harness).await?;
    let worker = harness.spawn(provider(&harness, PLENTY, USED));
    publish_archives(&harness).await?;
    harness.waiting(2).await?;

    publish_new_work(&harness).await?;

    harness.settled(IngestFamily::Documents, 1).await?;
    harness.settled(IngestFamily::Social, 2).await?;
    assert_eq!(harness.search_documents().await?, 2);
    assert_eq!(
        strings(&harness, WAITING).await?,
        ["archive:ai_archive", "archive:social"]
    );
    assert_eq!(
        strings(&harness, CHARGED).await?,
        ["inference", "inference"]
    );
    eventually("the owner is told once", || async {
        Ok(budget_messages(&harness).await?
            == ["The daily token limit for AI analysis of archives is reached. Imported and synchronized items wait until the next day (UTC)."])
    })
    .await?;
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn archive_work_is_analysed_while_the_shared_limit_is_used() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    use_limits(&harness).await?;
    let worker = harness.spawn(provider(&harness, USED, PLENTY));
    publish_new_work(&harness).await?;
    harness.waiting(2).await?;

    publish_archives(&harness).await?;

    harness.settled(IngestFamily::AiArchive, 1).await?;
    harness.settled(IngestFamily::Social, 2).await?;
    assert_eq!(harness.search_documents().await?, 2);
    assert_eq!(
        strings(&harness, WAITING).await?,
        ["new:documents", "new:social"]
    );
    assert_eq!(strings(&harness, CHARGED).await?, ["archive", "archive"]);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// A user who sends the link of a post that waits as archive work does not wait with it.
#[tokio::test]
async fn a_link_to_a_waiting_archive_post_is_analysed_at_once() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    use_limits(&harness).await?;
    let worker = harness.spawn(provider(&harness, PLENTY, USED));
    let mut post = social_payload("2026-08-17T10:00:00Z")?;
    publish(&harness, EVENT_A, CAPTURED, "ratatoskr-x", &post).await?;
    harness.waiting(1).await?;

    post.as_object_mut()
        .ok_or("no object")?
        .insert("operation_id".to_owned(), OPERATION.into());
    publish(&harness, EVENT_B, CAPTURED, "ratatoskr-x", &post).await?;

    harness.settled(IngestFamily::Social, 2).await?;
    assert_eq!(harness.search_documents().await?, 1);
    assert_eq!(strings(&harness, CHARGED).await?, ["inference"]);
    // The next window finds the analysis and pays nothing.
    harness.open_budget_window().await?;
    harness.waiting(0).await?;
    assert_eq!(strings(&harness, CHARGED).await?, ["inference"]);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// Only a higher limit admits it, and a smaller item does not wait for that.
#[tokio::test]
async fn an_item_above_the_whole_limit_waits_alone_for_a_higher_one() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let worker = harness.spawn(provider(&harness, PLENTY, 1));
    let long = "word ".repeat(2_000);
    let payload = presented_conversation(ARCHIVE_ID, "2026-08-17T10:00:00Z", &[&long])?;
    publish(
        &harness,
        EVENT_A,
        CONVERSATION_ADDED,
        "ratatoskr-chatgpt",
        &payload,
    )
    .await?;
    let post = social_payload("2026-08-17T10:00:00Z")?;
    publish(&harness, EVENT_B, CAPTURED, "ratatoskr-x", &post).await?;
    harness.waiting(2).await?;
    worker.stop().await?;

    // The conversation comes first in the table. It needs more than 2500 tokens, the post does not.
    let worker = harness.spawn(provider(&harness, PLENTY, 2_000));
    harness.waiting(1).await?;
    assert_eq!(strings(&harness, WAITING).await?, ["archive:ai_archive"]);
    assert_eq!(harness.search_documents().await?, 1);
    assert_eq!(budget_messages(&harness).await?, Vec::<String>::new());
    worker.stop().await?;

    let worker = harness.spawn(provider(&harness, PLENTY, 20_000));
    harness.waiting(0).await?;
    assert_eq!(harness.search_documents().await?, 2);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}
