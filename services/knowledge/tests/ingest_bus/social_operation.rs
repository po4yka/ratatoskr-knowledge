//! A post that a user sent has an operation, and Knowledge ends it once: with the analysis of the
//! post, with the reason why there is none, or as cancelled.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use ratatoskr_knowledge::ProviderError;
use ratatoskr_knowledge_service::IngestFamily;
use ratatoskr_operation_contracts::{OperationReported, OperationStatus};

use crate::capture_operation::{
    FIRST, Held, NOTIFICATIONS, SECOND, cancel, outcome, reported, reports, scripted,
    stored_analysis, warned,
};
use crate::fixtures::{
    CAPTURED, EVENT_A, EVENT_B, EVENT_C, EVENT_D, OWNER, REMOVED, SOCIAL_ANALYSIS, envelope,
    removal_payload, response, social_payload,
};
use crate::harness::{BROKER, Harness};
use crate::ingest_support::{TestResult, eventually};

const UPDATED: &str = "social.source.updated.v1";
const COMPLETED: &str = "evt.knowledge.analysis.completed.v1";
const EARLY: &str = "2026-08-17T10:00:00Z";
const LATE: &str = "2026-08-17T11:00:00Z";

/// One fact about the post of the fixtures, as a user sent its link.
struct Post {
    event_type: &'static str,
    captured_at: &'static str,
    operation: Option<&'static str>,
    digest: char,
    text: Option<&'static str>,
}

impl Post {
    fn sent(operation: &'static str, captured_at: &'static str) -> Self {
        Self {
            event_type: CAPTURED,
            captured_at,
            operation: Some(operation),
            digest: 'a',
            text: Some("A useful post."),
        }
    }

    /// The fact that a connector publishes when the post was already in the library.
    fn again(operation: &'static str, captured_at: &'static str) -> Self {
        Self {
            event_type: UPDATED,
            ..Self::sent(operation, captured_at)
        }
    }

    /// The fact of a synchronization, which nobody waits for.
    fn synced(captured_at: &'static str) -> Self {
        Self {
            operation: None,
            ..Self::sent(FIRST, captured_at)
        }
    }

    async fn publish(self, harness: &Harness, event_id: &str) -> TestResult {
        let mut payload = social_payload(self.captured_at)?;
        let digest = self.digest.to_string().repeat(64);
        let source = payload.pointer_mut("/source").ok_or("no source")?;
        let source = source.as_object_mut().ok_or("no object")?;
        source.extend([
            ("acquisition".to_owned(), "sent_link".into()),
            ("saved_authority".to_owned(), "explicit_user_capture".into()),
            (
                "content_digest".to_owned(),
                serde_json::json!({"algorithm": "sha256", "hex": digest}),
            ),
        ]);
        source.remove("text");
        source.extend(self.text.map(|text| ("text".to_owned(), text.into())));
        if let (Some(operation), Some(object)) = (self.operation, payload.as_object_mut()) {
            object.insert("operation_id".to_owned(), operation.into());
        }
        let bytes = envelope(
            event_id,
            self.event_type,
            "ratatoskr-x",
            Some(OWNER),
            &payload,
        );
        harness
            .publish(&format!("evt.{}", self.event_type), event_id, bytes)
            .await
    }
}

async fn remove(harness: &Harness, event_id: &str, removed_at: &str) -> TestResult {
    let payload = removal_payload(removed_at);
    let bytes = envelope(event_id, REMOVED, "ratatoskr-x", Some(OWNER), &payload);
    harness
        .publish("evt.social.source.removed.v1", event_id, bytes)
        .await
}

async fn ready(harness: &Harness) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let mut operations = Vec::new();
    for (envelope, _) in harness.facts_on(NOTIFICATIONS).await? {
        let raised =
            envelope.payload_as::<ratatoskr_notification_contracts::NotificationRaised>()?;
        operations.extend(raised.operation_ref.map(|value| value.to_string()));
    }
    operations.sort();
    Ok(operations)
}

fn message(report: &OperationReported) -> Option<String> {
    report
        .warnings
        .first()
        .map(|warning| warning.message.to_string())
}

#[tokio::test]
async fn a_sent_post_ends_with_its_analysis_and_a_repeated_one_with_the_same() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = scripted([Ok(response(SOCIAL_ANALYSIS))]);
    let worker = harness.spawn(Arc::clone(&provider));
    Post::sent(FIRST, EARLY).publish(&harness, EVENT_A).await?;
    Post::again(SECOND, LATE).publish(&harness, EVENT_B).await?;
    // A connector that publishes the fact of one operation twice gets no second report.
    Post::again(SECOND, LATE).publish(&harness, EVENT_C).await?;

    harness.settled(IngestFamily::Social, 3).await?;
    let found = reported(&harness, 2).await?;
    let analysis = stored_analysis(&harness).await?;
    for (report, operation) in found.iter().zip([FIRST, SECOND]) {
        assert_eq!(report.operation_id.0.to_string(), operation);
        assert_eq!(report.status, OperationStatus::Succeeded);
        assert_eq!(outcome(report), (vec![analysis.clone()], Vec::new()));
        assert!(report.stage.is_none());
    }
    assert_eq!(provider.call_count()?, 1);
    assert_eq!(harness.facts_on(COMPLETED).await?.len(), 1);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// A failure that a later delivery repairs ends nothing. The second operation comes between the two
/// deliveries of the first one, and both end when the analysis is there.
#[tokio::test]
async fn a_transient_failure_leaves_the_operations_running_until_the_analysis() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let provider = scripted([
        Err(ProviderError::Transient),
        Err(ProviderError::Transient),
        Ok(response(SOCIAL_ANALYSIS)),
    ]);
    let worker = harness.spawn(Arc::clone(&provider));
    Post::sent(FIRST, EARLY).publish(&harness, EVENT_A).await?;
    Post::again(SECOND, LATE).publish(&harness, EVENT_B).await?;
    for report in reported(&harness, 2).await? {
        assert_eq!(report.status, OperationStatus::Succeeded);
        assert_eq!(report.warnings, []);
    }
    assert_eq!(provider.call_count()?, 3);
    assert_eq!(ready(&harness).await?, Vec::<String>::new());
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// Only the member of the payload names an operation; the envelope of every fixture has a
/// correlation of one.
#[tokio::test]
async fn a_synchronized_post_reports_nothing() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let worker = harness.spawn(scripted([Ok(response(SOCIAL_ANALYSIS))]));
    Post::synced(EARLY).publish(&harness, EVENT_A).await?;
    harness.settled(IngestFamily::Social, 1).await?;
    assert_eq!(harness.search_documents().await?, 1);
    assert_eq!(reports(&harness).await?, []);
    assert_eq!(harness.rows_in(&["capture_operations"]).await?, 0);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// A synchronization can bring a newer revision before the sent one arrives. The user gets the
/// analysis of the post as it is now, and the old text is not paid for.
#[tokio::test]
async fn a_post_that_is_already_newer_ends_with_the_current_analysis() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = scripted([Ok(response(SOCIAL_ANALYSIS))]);
    let worker = harness.spawn(Arc::clone(&provider));
    Post::synced(LATE).publish(&harness, EVENT_B).await?;
    let old = Post {
        digest: 'b',
        ..Post::sent(FIRST, EARLY)
    };
    old.publish(&harness, EVENT_A).await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].status, OperationStatus::Succeeded);
    assert_eq!(
        outcome(&found[0]),
        (vec![stored_analysis(&harness).await?], Vec::new())
    );
    assert_eq!(provider.call_count()?, 1);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// Both operations end as deferred. One call later serves both, and the user gets the news of the
/// one analysis once, also after a synchronization that found an edited post came between.
#[tokio::test]
async fn operations_that_waited_share_one_call_and_one_notification() -> TestResult {
    for edited in [false, true] {
        let _serial = BROKER.lock().await;
        let harness = Harness::start_fast().await?;
        let provider = scripted([
            Err(ProviderError::BudgetExhausted),
            Err(ProviderError::BudgetExhausted),
            Err(ProviderError::BudgetExhausted),
            Ok(response(SOCIAL_ANALYSIS)),
        ]);
        let worker = harness.spawn(Arc::clone(&provider));
        Post::sent(FIRST, EARLY).publish(&harness, EVENT_A).await?;
        Post::again(SECOND, LATE).publish(&harness, EVENT_B).await?;
        for report in reported(&harness, 2).await? {
            assert_eq!(report.status, OperationStatus::PartiallySucceeded);
            assert_eq!(outcome(&report), warned("knowledge.analysis.deferred"));
            assert_eq!(
                message(&report).as_deref(),
                Some("The post is stored. Its analysis is deferred and comes later.")
            );
        }
        let synced = Post {
            digest: if edited { 'b' } else { 'a' },
            ..Post::synced("2026-08-17T12:00:00Z")
        };
        synced.publish(&harness, EVENT_C).await?;
        harness.waiting(3).await?;
        assert_eq!(ready(&harness).await?, Vec::<String>::new());

        harness.open_budget_window().await?;
        harness.waiting(0).await?;
        eventually("the user is told", || async {
            Ok(ready(&harness).await?.len() == 1)
        })
        .await?;
        assert_eq!(ready(&harness).await?, [format!("operation:{FIRST}")]);
        let told = "select count(*) from knowledge.capture_operations
                    where ready_raised_at is not null";
        assert_eq!(harness.count(told).await?, 2);
        assert_eq!(provider.call_count()?, 4);
        assert_eq!(reports(&harness).await?.len(), 2);
        assert_eq!(harness.search_documents().await?, 1);
        worker.stop().await?;
        harness.database.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_post_that_cannot_be_analysed_ends_in_part_with_its_cause() -> TestResult {
    let cases = [
        (
            vec![Err(ProviderError::Permanent), Err(ProviderError::Permanent)],
            "knowledge.analysis.provider_refused",
            "The post is stored, but the AI provider refused it.",
        ),
        (
            vec![
                Ok(response("{}")),
                Ok(response("{}")),
                Ok(response("{}")),
                Ok(response("{}")),
            ],
            "knowledge.analysis.answer_invalid",
            "The post is stored, but the AI provider gave no usable answer.",
        ),
    ];
    for (answers, code, text) in cases {
        let _serial = BROKER.lock().await;
        let harness = Harness::start().await?;
        let calls = answers.len();
        let provider = scripted(answers);
        let worker = harness.spawn(Arc::clone(&provider));
        Post::sent(FIRST, EARLY).publish(&harness, EVENT_A).await?;
        // The user sends the link again, which is one new try.
        Post::again(SECOND, LATE).publish(&harness, EVENT_B).await?;
        for report in reported(&harness, 2).await? {
            assert_eq!(report.status, OperationStatus::PartiallySucceeded);
            assert_eq!(outcome(&report), warned(code));
            assert_eq!(message(&report).as_deref(), Some(text));
        }
        assert_eq!(provider.call_count()?, calls);
        worker.stop().await?;
        harness.database.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_post_without_text_makes_no_call_and_ends_its_operation() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = scripted([]);
    let worker = harness.spawn(Arc::clone(&provider));
    let link = Post {
        text: None,
        ..Post::synced(EARLY)
    };
    link.publish(&harness, EVENT_A).await?;
    let sent = Post {
        text: None,
        ..Post::again(FIRST, LATE)
    };
    sent.publish(&harness, EVENT_B).await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].status, OperationStatus::PartiallySucceeded);
    assert_eq!(
        outcome(&found[0]),
        warned("knowledge.analysis.post_without_text")
    );
    harness.settled(IngestFamily::Social, 2).await?;
    assert_eq!(provider.call_count()?, 0);
    let left = ["analysis_runs", "deferred_deliveries"];
    assert_eq!(harness.rows_in(&left).await?, 0);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_post_that_was_removed_first_ends_its_operation_without_a_call() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = scripted([]);
    let worker = harness.spawn(Arc::clone(&provider));
    remove(&harness, EVENT_A, LATE).await?;
    harness.settled(IngestFamily::Social, 1).await?;
    Post::sent(FIRST, EARLY).publish(&harness, EVENT_B).await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].status, OperationStatus::PartiallySucceeded);
    assert_eq!(
        outcome(&found[0]),
        warned("knowledge.analysis.source_removed")
    );
    assert_eq!(provider.call_count()?, 0);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_cancel_during_the_call_ends_in_cancelled_and_keeps_the_paid_answer() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = Held::new();
    let mut config = harness.config();
    config.limits.provider_timeout_ms = 30_000;
    let worker = harness.spawn_with(config, Arc::clone(&provider));
    Post::sent(FIRST, EARLY).publish(&harness, EVENT_A).await?;
    eventually("the call has started", || async {
        Ok(provider.calls.load(Ordering::SeqCst) == 1)
    })
    .await?;
    // The second user of the running analysis waits for its end.
    Post::again(SECOND, LATE).publish(&harness, EVENT_B).await?;
    cancel(&harness, FIRST, OWNER).await?;
    eventually("the cancel is recorded", || async {
        Ok(harness
            .count(
                "select count(*) from knowledge.capture_operations
                 where cancel_requested_at is not null",
            )
            .await?
            == 1)
    })
    .await?;
    assert_eq!(reports(&harness).await?, []);
    provider.release.add_permits(1);
    let found = reported(&harness, 2).await?;
    assert_eq!(found[0].status, OperationStatus::Cancelled);
    assert_eq!(outcome(&found[0]), (Vec::new(), Vec::new()));
    assert_eq!(found[1].operation_id.0.to_string(), SECOND);
    assert_eq!(found[1].status, OperationStatus::Succeeded);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// The cancel of a sent post takes nothing from the synchronization that waited before it.
#[tokio::test]
async fn a_cancel_of_a_waiting_post_leaves_the_other_deliveries() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let provider = scripted([
        Err(ProviderError::BudgetExhausted),
        Err(ProviderError::BudgetExhausted),
        Ok(response(SOCIAL_ANALYSIS)),
    ]);
    let worker = harness.spawn(Arc::clone(&provider));
    Post::synced(EARLY).publish(&harness, EVENT_A).await?;
    harness.waiting(1).await?;
    Post::again(FIRST, LATE).publish(&harness, EVENT_B).await?;
    harness.waiting(2).await?;
    cancel(&harness, FIRST, OWNER).await?;
    harness.waiting(1).await?;
    assert_eq!(provider.call_count()?, 2);

    harness.open_budget_window().await?;
    harness.waiting(0).await?;
    assert_eq!(harness.search_documents().await?, 1);
    assert_eq!(provider.call_count()?, 3);
    let found = reported(&harness, 1).await?;
    assert_eq!(outcome(&found[0]), warned("knowledge.analysis.deferred"));
    assert_eq!(ready(&harness).await?, Vec::<String>::new());
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_cancel_that_arrives_first_makes_no_call() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = scripted([]);
    let worker = harness.spawn(Arc::clone(&provider));
    cancel(&harness, FIRST, OWNER).await?;
    eventually("the cancel is recorded", || async {
        Ok(harness.rows_in(&["capture_operations"]).await? == 1)
    })
    .await?;
    Post::sent(FIRST, EARLY).publish(&harness, EVENT_D).await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].status, OperationStatus::Cancelled);
    assert_eq!(provider.call_count()?, 0);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// A connector got no text for a post that the library has with one. The operation ends with the
/// analysis of the text.
#[tokio::test]
async fn a_repeated_post_without_text_ends_with_the_analysis_of_its_text() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = scripted([Ok(response(SOCIAL_ANALYSIS))]);
    let worker = harness.spawn(Arc::clone(&provider));
    Post::synced(EARLY).publish(&harness, EVENT_A).await?;
    let link = Post {
        text: None,
        digest: 'b',
        ..Post::again(FIRST, LATE)
    };
    link.publish(&harness, EVENT_B).await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].status, OperationStatus::Succeeded);
    let analysis = stored_analysis(&harness).await?;
    assert_eq!(outcome(&found[0]), (vec![analysis], Vec::new()));
    assert_eq!(provider.call_count()?, 1);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}
