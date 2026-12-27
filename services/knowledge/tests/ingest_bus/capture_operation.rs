//! The operation of a capture lasts until its analysis ends: Knowledge reports how it ended, and a
//! cancel stops the analysis before the next paid call.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ratatoskr_knowledge::{
    GenerationRequest, LlmProvider, ProviderError, ProviderFailure, ProviderIdentity,
    ProviderResponse, Reanalyses, ScriptedProvider, read_analysis,
};
use ratatoskr_knowledge_service::IngestFamily;
use ratatoskr_notification_contracts::{NotificationClass, NotificationRaised};
use ratatoskr_operation_contracts::{OperationReported, OperationStatus};
use ratatoskr_service_runtime::Backoff;
use tokio::sync::Semaphore;

use crate::fixtures::{
    ARTICLE_ANALYSIS, EVENT_A, EVENT_B, OTHER_OWNER, OWNER, SOCIAL_ANALYSIS, cancel_command,
    envelope, extracted_document, response,
};
use crate::harness::{BROKER, Harness};
use crate::ingest_support::{TestResult, eventually};

pub(crate) const FIRST: &str = "018f0000-0000-7000-8000-00000000ca01";
pub(crate) const SECOND: &str = "018f0000-0000-7000-8000-00000000ca02";
pub(crate) const NOTIFICATIONS: &str = "evt.platform.notification.raised.v1";
const REPORTS: &str = "evt.platform.operation.reported.v1";

/// Publishes the extracted document as the capture `operation` hands it over.
async fn publish_document(
    harness: &Harness,
    event_id: &str,
    operation: Option<&str>,
) -> TestResult {
    let mut payload = extracted_document()?;
    if let (Some(operation), Some(object)) = (operation, payload.as_object_mut()) {
        object.insert("operation_id".to_owned(), serde_json::json!(operation));
    }
    let bytes = envelope(
        event_id,
        "content.document.extracted.v1",
        "ratatoskr-extractor",
        Some(OWNER),
        &payload,
    );
    harness
        .publish("evt.content.document.extracted.v1", event_id, bytes)
        .await
}

/// Publishes the cancel command of `operation` as Platform sends it.
pub(crate) async fn cancel(harness: &Harness, operation: &str, tenant: &str) -> TestResult {
    let command_id = uuid::Uuid::now_v7().to_string();
    harness
        .publish(
            "cmd.platform.operation.cancel_requested.v1",
            &command_id,
            cancel_command(operation, tenant)?,
        )
        .await
}

/// Every report on the bus, after its envelope and its status rules were checked.
pub(crate) async fn reports(
    harness: &Harness,
) -> Result<Vec<OperationReported>, Box<dyn std::error::Error>> {
    let mut found = Vec::new();
    for (envelope, _) in harness.facts_on(REPORTS).await? {
        assert_eq!(envelope.producer.as_str(), "ratatoskr-knowledge");
        assert_eq!(
            envelope
                .tenant_id
                .map(|tenant| tenant.to_string())
                .as_deref(),
            Some(OWNER)
        );
        let report = envelope.payload_as::<OperationReported>()?;
        report.validate()?;
        assert_eq!(
            envelope.aggregate_id.to_string(),
            format!("operation:{}", report.operation_id.0)
        );
        found.push(report);
    }
    Ok(found)
}

/// Waits for `count` reports and returns them.
pub(crate) async fn reported(
    harness: &Harness,
    count: usize,
) -> Result<Vec<OperationReported>, Box<dyn std::error::Error>> {
    eventually("the operations are reported", || async {
        Ok(reports(harness).await?.len() == count)
    })
    .await?;
    reports(harness).await
}

/// The reported analysis reference and the warning codes.
pub(crate) fn outcome(report: &OperationReported) -> (Vec<String>, Vec<String>) {
    (
        report
            .results
            .iter()
            .map(|result| format!("{} {}", result.result_kind.as_str(), result.target))
            .collect(),
        report
            .warnings
            .iter()
            .map(|warning| warning.code.as_str().to_owned())
            .collect(),
    )
}

/// The outcome of a report that has no result and warns with `code`.
pub(crate) fn warned(code: &str) -> (Vec<String>, Vec<String>) {
    (Vec::new(), vec![code.to_owned()])
}

pub(crate) async fn stored_analysis(harness: &Harness) -> Result<String, sqlx::Error> {
    let id: uuid::Uuid =
        sqlx::query_scalar("select latest_output_id from knowledge.search_documents")
            .fetch_one(harness.database.database.pool())
            .await?;
    Ok(format!("knowledge.analysis analysis:{id}"))
}

pub(crate) fn scripted(
    outcomes: impl IntoIterator<Item = Result<ProviderResponse, ProviderError>>,
) -> Arc<ScriptedProvider> {
    Arc::new(ScriptedProvider::new(outcomes))
}

/// Holds every call until the test lets it answer.
#[derive(Debug)]
pub(crate) struct Held {
    pub(crate) calls: AtomicUsize,
    pub(crate) release: Semaphore,
}

impl Held {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            release: Semaphore::new(0),
        })
    }
}

impl LlmProvider for Held {
    fn identity(&self) -> ProviderIdentity {
        ProviderIdentity {
            provider: "scripted_fake".to_owned(),
            model: "fake_default_v1".to_owned(),
        }
    }

    fn generate_json(
        &self,
        request: GenerationRequest,
    ) -> impl Future<Output = Result<ProviderResponse, ProviderFailure>> + Send {
        self.calls.fetch_add(1, Ordering::SeqCst);
        async move {
            match self.release.acquire().await {
                Ok(permit) => permit.forget(),
                Err(_) => return Err(ProviderFailure::from(ProviderError::Internal)),
            }
            Ok(response(match request.prompt_version.as_str() {
                "social_prompt_v1" => SOCIAL_ANALYSIS,
                _ => ARTICLE_ANALYSIS,
            }))
        }
    }
}

#[tokio::test]
async fn a_capture_ends_with_its_analysis_and_a_repeated_one_with_the_same() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = scripted([Ok(response(ARTICLE_ANALYSIS))]);
    let worker = harness.spawn(Arc::clone(&provider));
    publish_document(&harness, EVENT_A, Some(FIRST)).await?;
    publish_document(&harness, EVENT_B, Some(SECOND)).await?;

    let found = reported(&harness, 2).await?;
    let analysis = stored_analysis(&harness).await?;
    for (report, operation) in found.iter().zip([FIRST, SECOND]) {
        assert_eq!(report.operation_id.0.to_string(), operation);
        assert_eq!(report.status, OperationStatus::Succeeded);
        assert_eq!(outcome(report), (vec![analysis.clone()], Vec::new()));
    }
    assert_eq!(provider.call_count()?, 1);
    // A client opens the analysis with the id of the report.
    let target = found[0].results[0].target.to_string();
    let id = target.strip_prefix("analysis:").ok_or("no analysis id")?;
    let read = read_analysis(&harness.database.database, OWNER, id.parse()?).await?;
    assert_eq!(read.family, "article");
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_document_without_an_operation_reports_nothing() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let worker = harness.spawn(scripted([Ok(response(ARTICLE_ANALYSIS))]));
    publish_document(&harness, EVENT_A, None).await?;
    // The second capture has an operation, so its report shows that the first one had its turn.
    publish_document(&harness, EVENT_B, Some(SECOND)).await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].operation_id.0.to_string(), SECOND);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn an_analysis_that_failed_for_good_ends_the_capture_in_part() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = scripted([Err(ProviderError::Permanent), Err(ProviderError::Permanent)]);
    let worker = harness.spawn(Arc::clone(&provider));
    publish_document(&harness, EVENT_A, Some(FIRST)).await?;
    // The user sends the page again, which is one new try.
    publish_document(&harness, EVENT_B, Some(SECOND)).await?;
    for report in reported(&harness, 2).await? {
        assert_eq!(report.status, OperationStatus::PartiallySucceeded);
        assert_eq!(
            outcome(&report),
            warned("knowledge.analysis.provider_refused")
        );
    }
    assert_eq!(provider.call_count()?, 2);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn an_answer_that_stays_invalid_ends_the_capture_in_part() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let worker = harness.spawn(scripted([Ok(response("{}")), Ok(response("{}"))]));
    publish_document(&harness, EVENT_A, Some(FIRST)).await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].status, OperationStatus::PartiallySucceeded);
    assert_eq!(
        outcome(&found[0]),
        warned("knowledge.analysis.answer_invalid")
    );
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// The run and the code of its end.
async fn run_end(harness: &Harness) -> Result<(String, Option<String>), sqlx::Error> {
    sqlx::query_as("select state, failure_code from knowledge.analysis_runs")
        .fetch_one(harness.database.database.pool())
        .await
}

/// The run ends with the reason of the refusal. When an operator raises the limit, the next capture
/// of the same document is analysed.
#[tokio::test]
async fn a_document_that_does_not_fit_ends_its_run_until_the_limit_is_raised() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let mut config = harness.config();
    config.limits.context_characters = 10;
    let provider = scripted([Ok(response(ARTICLE_ANALYSIS))]);
    let worker = harness.spawn_with(config, Arc::clone(&provider));
    publish_document(&harness, EVENT_A, Some(FIRST)).await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].status, OperationStatus::PartiallySucceeded);
    assert_eq!(
        outcome(&found[0]),
        warned("knowledge.analysis.document_too_large")
    );
    assert_eq!(
        run_end(&harness).await?,
        ("failed".to_owned(), Some("document_too_large".to_owned()))
    );
    assert_eq!(provider.call_count()?, 0);
    worker.stop().await?;

    let worker = harness.spawn(Arc::clone(&provider));
    publish_document(&harness, EVENT_B, Some(SECOND)).await?;
    let found = reported(&harness, 2).await?;
    assert_eq!(found[1].status, OperationStatus::Succeeded);
    assert_eq!(run_end(&harness).await?.1, None);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_document_without_content_ends_its_run() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = scripted([]);
    let worker = harness.spawn(Arc::clone(&provider));
    let mut payload = extracted_document()?;
    payload["document"]["blocks"] = serde_json::json!([]);
    payload["operation_id"] = serde_json::json!(FIRST);
    let bytes = envelope(
        EVENT_A,
        "content.document.extracted.v1",
        "ratatoskr-extractor",
        Some(OWNER),
        &payload,
    );
    harness
        .publish("evt.content.document.extracted.v1", EVENT_A, bytes)
        .await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(
        outcome(&found[0]),
        warned("knowledge.analysis.document_empty")
    );
    assert_eq!(
        run_end(&harness).await?,
        ("failed".to_owned(), Some("document_empty".to_owned()))
    );
    assert_eq!(provider.call_count()?, 0);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// A spent budget and an operator-fixable refusal have no near end, so the operation ends and the
/// analysis still comes later.
#[tokio::test]
async fn a_long_wait_ends_the_capture_and_the_analysis_still_comes() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let worker = harness.spawn(scripted([
        Err(ProviderError::BudgetExhausted),
        Err(ProviderError::OperatorAction),
        Ok(response(ARTICLE_ANALYSIS)),
    ]));
    publish_document(&harness, EVENT_A, Some(FIRST)).await?;
    harness.waiting(1).await?;
    harness.open_budget_window().await?;
    eventually("the document is searchable", || async {
        Ok(harness.search_documents().await? == 1)
    })
    .await?;
    harness.settled(IngestFamily::Documents, 1).await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].status, OperationStatus::PartiallySucceeded);
    assert_eq!(outcome(&found[0]), warned("knowledge.analysis.deferred"));
    // The operation is over, so a notification brings the news that the analysis is there.
    eventually("the notification is on the bus", || async {
        Ok(harness.facts_on(NOTIFICATIONS).await?.len() == 1)
    })
    .await?;
    let raised = harness.facts_on(NOTIFICATIONS).await?;
    let raised = raised[0].0.payload_as::<NotificationRaised>()?;
    assert_eq!(raised.class, NotificationClass::AnalysisReady);
    assert_eq!(raised.recipient.to_string(), OWNER);
    assert_eq!(
        raised.operation_ref.map(|value| value.to_string()),
        Some(format!("operation:{FIRST}"))
    );
    assert_eq!(
        raised
            .analysis_ref
            .map(|value| format!("knowledge.analysis {value}")),
        Some(stored_analysis(&harness).await?)
    );
    // The relay deletes the published row after 7 days. The same capture is no news then.
    sqlx::query("delete from knowledge.outbox")
        .execute(harness.database.database.pool())
        .await?;
    publish_document(&harness, EVENT_B, Some(FIRST)).await?;
    harness.settled(IngestFamily::Documents, 2).await?;
    assert_eq!(harness.rows_in(&["outbox"]).await?, 0);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// The wait ended the operation, so nothing more is reported. The analysis that nobody wants any
/// more is not made, and the text of the document does not stay in the row.
#[tokio::test]
async fn a_cancel_ends_an_analysis_that_waits() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let provider = scripted([
        Err(ProviderError::BudgetExhausted),
        Ok(response(ARTICLE_ANALYSIS)),
    ]);
    let worker = harness.spawn(Arc::clone(&provider));
    publish_document(&harness, EVENT_A, Some(FIRST)).await?;
    harness.waiting(1).await?;
    reported(&harness, 1).await?;

    cancel(&harness, FIRST, OWNER).await?;

    harness.waiting(0).await?;
    assert_eq!(provider.call_count()?, 1);
    assert_eq!(harness.search_documents().await?, 0);
    let found = reported(&harness, 1).await?;
    assert_eq!(outcome(&found[0]), warned("knowledge.analysis.deferred"));
    assert_eq!(harness.facts_on(NOTIFICATIONS).await?.len(), 0);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_cancel_that_arrives_first_stores_the_document_and_makes_no_call() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = scripted([Ok(response(ARTICLE_ANALYSIS))]);
    let worker = harness.spawn(Arc::clone(&provider));
    cancel(&harness, FIRST, OWNER).await?;
    eventually("the cancel is recorded", || async {
        Ok(harness.rows_in(&["capture_operations"]).await? == 1)
    })
    .await?;
    assert!(
        reports(&harness).await?.is_empty(),
        "an operation that Knowledge does not know is not reported"
    );
    publish_document(&harness, EVENT_A, Some(FIRST)).await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].status, OperationStatus::Cancelled);
    assert_eq!(outcome(&found[0]), (Vec::new(), Vec::new()));
    assert_eq!(provider.call_count()?, 0);
    assert_eq!(harness.rows_in(&["source_refs"]).await?, 1);

    // Another capture of the same document is not cancelled.
    publish_document(&harness, EVENT_B, Some(SECOND)).await?;
    let found = reported(&harness, 2).await?;
    assert_eq!(found[1].status, OperationStatus::Succeeded);
    assert_eq!(provider.call_count()?, 1);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_cancel_during_a_call_ends_in_cancelled_and_keeps_the_paid_answer() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = Held::new();
    let mut config = harness.config();
    config.limits.provider_timeout_ms = 30_000;
    let worker = harness.spawn_with(config, Arc::clone(&provider));
    publish_document(&harness, EVENT_A, Some(FIRST)).await?;
    eventually("the call has started", || async {
        Ok(provider.calls.load(Ordering::SeqCst) == 1)
    })
    .await?;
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
    assert!(
        reports(&harness).await?.is_empty(),
        "the call still runs, so nothing is confirmed yet"
    );
    provider.release.add_permits(1);
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].status, OperationStatus::Cancelled);
    assert_eq!(harness.search_documents().await?, 0);

    // The answer was paid for, so the next capture of the document takes it without a call.
    publish_document(&harness, EVENT_B, Some(SECOND)).await?;
    let found = reported(&harness, 2).await?;
    assert_eq!(found[1].status, OperationStatus::Succeeded);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// The next delivery is half a minute away, and the user does not wait for it.
#[tokio::test]
async fn a_cancel_of_a_waiting_analysis_is_confirmed_at_once() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start()
        .await?
        .with_schedule(Backoff::fixed(Duration::from_secs(30)));
    let provider = scripted([Err(ProviderError::Transient), Err(ProviderError::Transient)]);
    let worker = harness.spawn(Arc::clone(&provider));
    publish_document(&harness, EVENT_A, Some(FIRST)).await?;
    eventually("the analysis waits for its next delivery", || async {
        Ok(harness
            .count("select count(*) from knowledge.analysis_runs where state = 'failed'")
            .await?
            == 1)
    })
    .await?;
    let asked = std::time::Instant::now();
    cancel(&harness, FIRST, OWNER).await?;
    let found = reported(&harness, 1).await?;
    assert!(asked.elapsed() < Duration::from_secs(15));
    assert_eq!(found[0].status, OperationStatus::Cancelled);
    assert_eq!(provider.call_count()?, 2);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_cancel_of_another_owner_or_after_the_end_changes_nothing() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let worker = harness.spawn(scripted([Ok(response(ARTICLE_ANALYSIS))]));
    cancel(&harness, FIRST, OTHER_OWNER).await?;
    eventually("the first cancel is recorded", || async {
        Ok(harness.rows_in(&["capture_operations"]).await? == 1)
    })
    .await?;
    publish_document(&harness, EVENT_A, Some(FIRST)).await?;
    let found = reported(&harness, 1).await?;
    assert_eq!(found[0].status, OperationStatus::Succeeded);

    cancel(&harness, FIRST, OWNER).await?;
    // The cancels are read in order, so the third one shows that the second had its turn.
    cancel(&harness, SECOND, OWNER).await?;
    eventually("the last cancel is recorded", || async {
        Ok(harness.rows_in(&["capture_operations"]).await? == 3)
    })
    .await?;
    assert_eq!(reports(&harness).await?.len(), 1);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// The process makes the repeat that the user asked for, and its operation ends on the bus.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_is_made_and_reported() -> TestResult {
    let _broker = BROKER.lock().await;
    let harness = Harness::start().await?;
    let provider = Arc::new(ScriptedProvider::new([
        Ok(response(ARTICLE_ANALYSIS)),
        Ok(response(ARTICLE_ANALYSIS)),
    ]));
    let worker = harness.spawn(Arc::clone(&provider));
    publish_document(&harness, EVENT_A, None).await?;
    eventually("the document is analysed", || async {
        Ok(harness.search_documents().await? == 1)
    })
    .await?;
    let first = stored_analysis(&harness).await?;
    let id = first.rsplit(':').next().unwrap_or_default().parse()?;
    Reanalyses::new(&harness.database.database)
        .request(OWNER, id, FIRST.parse()?)
        .await?;

    let report = reported(&harness, 1).await?.remove(0);
    assert_eq!(report.status, OperationStatus::Succeeded);
    let second = stored_analysis(&harness).await?;
    assert_ne!(second, first);
    assert_eq!(outcome(&report), (vec![second], Vec::new()));
    assert_eq!(provider.call_count()?, 2);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}
