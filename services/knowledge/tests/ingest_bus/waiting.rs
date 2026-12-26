//! A delivery that waits for a spend budget or an operator waits in the database: its message can
//! leave the stream, and a deletion, a newer revision or a restart still reaches it.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use ratatoskr_github_contracts::{AnalysisFailureCode, RepositoryAnalysisFailed};
use ratatoskr_identifiers::RepositoryAnalysisRequestId;
use ratatoskr_knowledge::{
    GenerationRequest, LlmProvider, ProviderError, ProviderFailure, ProviderIdentity,
    ProviderResponse, delete_tenant,
};
use ratatoskr_knowledge_service::{EVENTS_STREAM, IngestFamily};

use crate::fixtures::{
    ARTICLE_ANALYSIS, CAPTURED, EVENT_A, EVENT_B, EVENT_C, HttpStub, OTHER_OWNER, OWNER, README,
    REMOVED, REPOSITORY_ANALYSIS_PRESENT, REPOSITORY_REQUESTED, SOCIAL_ANALYSIS, envelope,
    extracted_document, removal_payload, repository_request, response, social_payload,
};
use crate::harness::{BROKER, Harness};
use crate::ingest_support::{TestResult, eventually};
use crate::log_capture::capture;
use crate::repository::{publish_request, readme_path};

const COMPLETED: &str = "evt.knowledge.analysis.completed.v1";
const REPOSITORY_FAILED: &str = "evt.knowledge.repository_analysis.failed.v1";
const REPOSITORY_COMPLETED: &str = "evt.knowledge.repository_analysis.completed.v1";

/// Refuses every call with one error until it is opened, and then answers each family.
#[derive(Debug)]
struct Gate {
    refusal: Mutex<Option<ProviderError>>,
    refused: Mutex<usize>,
    answered: Mutex<usize>,
}

impl Gate {
    fn closed(refusal: ProviderError) -> Arc<Self> {
        Arc::new(Self {
            refusal: Mutex::new(Some(refusal)),
            refused: Mutex::new(0),
            answered: Mutex::new(0),
        })
    }

    fn open(&self) {
        *self.refusal.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    fn refused(&self) -> usize {
        *self.refused.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn answered(&self) -> usize {
        *self.answered.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn answer(&self, request: &GenerationRequest) -> Result<ProviderResponse, ProviderFailure> {
        let refusal = self.refusal.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(error) = *refusal {
            *self.refused.lock().unwrap_or_else(PoisonError::into_inner) += 1;
            return Err(error.into());
        }
        *self.answered.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        Ok(response(match request.prompt_version.as_str() {
            "article_prompt_v1" => ARTICLE_ANALYSIS,
            "repository_prompt_v1" => REPOSITORY_ANALYSIS_PRESENT,
            _ => SOCIAL_ANALYSIS,
        }))
    }
}

impl LlmProvider for Gate {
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
        std::future::ready(self.answer(&request))
    }
}

/// Publishes a capture of the one social source of `owner`, whose content has `digest`.
pub(crate) async fn capture_post(
    harness: &Harness,
    event_id: &str,
    owner: &str,
    captured_at: &str,
    digest: char,
) -> TestResult {
    let mut payload = social_payload(captured_at)?;
    for (field, value) in [
        ("/source/owner", owner.to_owned()),
        ("/source/content_digest/hex", digest.to_string().repeat(64)),
    ] {
        *payload.pointer_mut(field).ok_or("no such field")? = serde_json::json!(value);
    }
    let bytes = envelope(event_id, CAPTURED, "ratatoskr-x", Some(owner), &payload);
    harness
        .publish("evt.social.source.captured.v1", event_id, bytes)
        .await
}

async fn publish_document(harness: &Harness, event_id: &str) -> TestResult {
    let bytes = envelope(
        event_id,
        "content.document.extracted.v1",
        "ratatoskr-extractor",
        Some(OWNER),
        &extracted_document()?,
    );
    harness
        .publish("evt.content.document.extracted.v1", event_id, bytes)
        .await
}

async fn completed(harness: &Harness, subject: &str, count: usize) -> TestResult {
    eventually("the completion facts are published", || async {
        Ok(harness.facts_on(subject).await?.len() == count)
    })
    .await
}

/// How many refusals the rows of the waiting deliveries record.
async fn refusals_stored(harness: &Harness) -> Result<i64, sqlx::Error> {
    harness
        .count("select coalesce(sum(attempts), 0)::bigint from knowledge.deferred_deliveries")
        .await
}

/// The wait has no limit in time, because nothing of it depends on the stream. The operator sees
/// how many wait, and neither the log nor a label shows what.
#[tokio::test]
async fn a_delivery_is_finished_after_its_message_left_the_stream() -> TestResult {
    let _serial = BROKER.lock().await;
    let (logs, _guard) = capture();
    let harness = Harness::start_fast().await?;
    let provider = Gate::closed(ProviderError::BudgetExhausted);
    let worker = harness.spawn(Arc::clone(&provider));
    capture_post(&harness, EVENT_A, OWNER, "2026-08-17T10:00:00Z", 'a').await?;
    publish_document(&harness, EVENT_B).await?;
    harness.waiting(2).await?;
    harness.settled(IngestFamily::Social, 1).await?;
    harness.settled(IngestFamily::Documents, 1).await?;
    let stream = harness.context().get_stream(EVENTS_STREAM).await?;
    stream.purge().await?;
    eventually("the gauge shows them", || async {
        let text = harness.metrics.render();
        Ok(
            text.contains("\nratatoskr_knowledge_deferred_deliveries 2\n")
                && text.contains("\nratatoskr_knowledge_deferred_oldest_seconds "),
        )
    })
    .await?;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(provider.refused(), 2, "no call before the next window");

    provider.open();
    harness.open_budget_window().await?;

    harness.waiting(0).await?;
    completed(&harness, COMPLETED, 1).await?;
    assert_eq!(harness.search_documents().await?, 2);
    assert_eq!(provider.answered(), 2);
    assert_eq!(logs.lines_containing("useful post"), 0, "no content");
    assert_eq!(logs.lines_containing("Quokka"), 0, "no title");
    assert_eq!(logs.lines_containing(OWNER), 0, "no tenant");
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// The process stops after the row is committed and before the message is acknowledged: the
/// message comes back, and there is still one row and one analysis.
#[tokio::test]
async fn a_crash_before_the_acknowledgement_stores_one_delivery() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let provider = Gate::closed(ProviderError::BudgetExhausted);
    // The row is there, as the stopped process left it, and the bus has the message.
    let worker = harness.spawn(Arc::clone(&provider));
    capture_post(&harness, EVENT_A, OWNER, "2026-08-17T10:00:00Z", 'a').await?;
    harness.waiting(1).await?;
    worker.kill().await;
    let refused_before = refusals_stored(&harness).await?;
    let stream = harness.context().get_stream(EVENTS_STREAM).await?;
    let stored = stream.get_raw_message(1).await?;
    harness
        .publish(
            "evt.social.source.captured.v1",
            "again",
            stored.payload.to_vec(),
        )
        .await?;

    let worker = harness.spawn(Arc::clone(&provider));
    eventually("the message is handled again", || async {
        let (open, pending, _) = harness.durable(IngestFamily::Social).await?;
        Ok(open == 0 && pending == 0)
    })
    .await?;
    // The start made the row due. Its refusal is stored after the provider answered, and it would
    // move the row out of a window that opened before.
    eventually("the refusal after the restart is stored", || async {
        Ok(refusals_stored(&harness).await? > refused_before)
    })
    .await?;
    assert_eq!(harness.rows_in(&["deferred_deliveries"]).await?, 1);
    provider.open();
    harness.open_budget_window().await?;
    harness.waiting(0).await?;
    completed(&harness, COMPLETED, 1).await?;
    assert_eq!(provider.answered(), 1);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// The process stops after the handler finished and before the row is deleted: the row is handled
/// again, which makes no second call and no second fact. The start also makes it due.
#[tokio::test]
async fn a_crash_before_the_row_is_deleted_repeats_nothing() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let provider = Gate::closed(ProviderError::BudgetExhausted);
    let worker = harness.spawn(Arc::clone(&provider));
    capture_post(&harness, EVENT_A, OWNER, "2026-08-17T10:00:00Z", 'a').await?;
    harness.waiting(1).await?;
    sqlx::raw_sql(
        "create function knowledge.keep_deferred() returns trigger language plpgsql as $$
         begin raise exception 'the process stopped here'; end $$;
         create trigger keep_deferred before delete on knowledge.deferred_deliveries
             for each row execute function knowledge.keep_deferred();",
    )
    .execute(harness.database.database.pool())
    .await?;
    provider.open();
    harness.open_budget_window().await?;
    completed(&harness, COMPLETED, 1).await?;
    worker.kill().await;
    assert_eq!(harness.rows_in(&["deferred_deliveries"]).await?, 1);
    sqlx::raw_sql(
        "drop trigger keep_deferred on knowledge.deferred_deliveries;
         update knowledge.deferred_deliveries set next_attempt_at = now() + interval '1 day'",
    )
    .execute(harness.database.database.pool())
    .await?;

    let worker = harness.spawn(Arc::clone(&provider));
    harness.waiting(0).await?;
    assert_eq!(provider.answered(), 1);
    assert_eq!(harness.rows_in(&["analysis_outputs"]).await?, 1);
    assert_eq!(harness.facts_on(COMPLETED).await?.len(), 1);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// Two tenants wait for the operator. One of them asks the provider for both, and both are
/// finished once it answers.
#[tokio::test]
async fn one_delivery_asks_for_all_that_wait_for_the_operator() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let provider = Gate::closed(ProviderError::OperatorAction);
    let worker = harness.spawn(Arc::clone(&provider));
    capture_post(&harness, EVENT_A, OWNER, "2026-08-17T10:00:00Z", 'a').await?;
    capture_post(&harness, EVENT_B, OTHER_OWNER, "2026-08-17T10:00:00Z", 'a').await?;
    harness.waiting(2).await?;
    eventually("the provider is asked again", || async {
        Ok(provider.refused() >= 6)
    })
    .await?;
    let due_together: bool = sqlx::query_scalar(
        "select count(distinct next_attempt_at) = 1 from knowledge.deferred_deliveries",
    )
    .fetch_one(harness.database.database.pool())
    .await?;
    assert!(due_together);

    provider.open();
    harness.waiting(0).await?;
    completed(&harness, COMPLETED, 2).await?;
    assert_eq!(provider.answered(), 2);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_deletion_reaches_a_delivery_that_waits() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let provider = Gate::closed(ProviderError::BudgetExhausted);
    let worker = harness.spawn(Arc::clone(&provider));
    capture_post(&harness, EVENT_A, OWNER, "2026-08-17T10:00:00Z", 'a').await?;
    capture_post(&harness, EVENT_B, OTHER_OWNER, "2026-08-17T10:00:00Z", 'a').await?;
    publish_document(&harness, EVENT_C).await?;
    harness.waiting(3).await?;

    let removal = "018f0000-0000-7000-8000-000000000b21";
    let payload = removal_payload("2026-08-18T10:00:00Z");
    let bytes = envelope(removal, REMOVED, "ratatoskr-x", Some(OWNER), &payload);
    harness
        .publish("evt.social.source.removed.v1", removal, bytes)
        .await?;
    harness.waiting(2).await?;
    let blobs = ratatoskr_knowledge::BlobStore::new(harness.blob_root(), 65_536);
    let receipt = delete_tenant(&harness.database.database, &blobs, OWNER).await?;
    assert_eq!(receipt.counts.deferred_deliveries, 1);

    provider.open();
    harness.open_budget_window().await?;
    harness.waiting(0).await?;
    completed(&harness, COMPLETED, 1).await?;
    assert_eq!(provider.answered(), 1, "only the other tenant is analysed");
    assert_eq!(
        harness
            .count(
                "select count(*) from knowledge.source_refs
                 where tenant_ref = 'user:018f0000-0000-7000-8000-000000000005'"
            )
            .await?,
        0
    );
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// The older revision holds the full text, and nobody analyses it any more.
#[tokio::test]
async fn a_newer_revision_takes_the_older_one_away() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let provider = Gate::closed(ProviderError::BudgetExhausted);
    let worker = harness.spawn(Arc::clone(&provider));
    capture_post(&harness, EVENT_A, OWNER, "2026-08-17T10:00:00Z", 'a').await?;
    harness.waiting(1).await?;
    capture_post(&harness, EVENT_B, OWNER, "2026-08-18T10:00:00Z", 'b').await?;
    harness.settled(IngestFamily::Social, 2).await?;

    let waiting: Vec<uuid::Uuid> =
        sqlx::query_scalar("select event_id from knowledge.deferred_deliveries")
            .fetch_all(harness.database.database.pool())
            .await?;
    assert_eq!(waiting, [EVENT_B.parse::<uuid::Uuid>()?]);
    let kept: Vec<uuid::Uuid> =
        sqlx::query_scalar("select event_id from knowledge.source_analysis_inbox")
            .fetch_all(harness.database.database.pool())
            .await?;
    assert_eq!(kept, waiting);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// The Catalog keeps a request open until a terminal fact comes, so the replaced one gets it.
#[tokio::test]
async fn a_newer_repository_request_settles_the_one_that_waits() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let provider = Gate::closed(ProviderError::BudgetExhausted);
    let stub = HttpStub::start(vec![(readme_path(), 200, README.to_vec())]).await?;
    let config = publish_request(&harness, &stub).await?;
    let worker = harness.spawn_with(config, Arc::clone(&provider));
    harness.waiting(1).await?;
    let mut newer = repository_request(OWNER, Some(README))?;
    let older_id = newer.request_id;
    newer.request_id = RepositoryAnalysisRequestId::parse("018f0000-0000-7000-8000-000000000703")?;
    newer.source_revision.attributes_digest.hex = "c".repeat(64).parse()?;
    newer.idempotency_key.hex = "d".repeat(64).parse()?;
    let bytes = envelope(
        EVENT_B,
        REPOSITORY_REQUESTED,
        "ratatoskr-github",
        Some(OWNER),
        &serde_json::to_value(&newer)?,
    );
    harness
        .publish(
            "evt.knowledge.repository_analysis.requested.v1",
            EVENT_B,
            bytes,
        )
        .await?;
    completed(&harness, REPOSITORY_FAILED, 1).await?;
    let failed = harness.facts_on(REPOSITORY_FAILED).await?;
    let failed = failed[0].0.payload_as::<RepositoryAnalysisFailed>()?;
    assert_eq!(failed.request_id, older_id);
    assert_eq!(
        (failed.failure_code, failed.retryable),
        (AnalysisFailureCode::DependencyUnavailable, true)
    );
    harness.settled(IngestFamily::Repository, 2).await?;
    harness.waiting(1).await?;

    provider.open();
    harness.open_budget_window().await?;
    completed(&harness, REPOSITORY_COMPLETED, 1).await?;
    assert_eq!(provider.answered(), 1);
    assert_eq!(harness.facts_on(REPOSITORY_FAILED).await?.len(), 1);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// The README source is gone when the budget is back. The request is tried again and not settled at
/// the first failure, and after seven days of failures it gets the failure of its family.
#[tokio::test]
async fn a_failure_after_the_wait_ends_after_seven_days() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start_fast().await?;
    let provider = Gate::closed(ProviderError::BudgetExhausted);
    let replies = vec![(200, README.to_vec()), (503, Vec::new())];
    let stub = HttpStub::start_scripted(vec![(readme_path(), replies)]).await?;
    let config = publish_request(&harness, &stub).await?;
    let worker = harness.spawn_with(config, Arc::clone(&provider));
    harness.waiting(1).await?;
    provider.open();
    harness.open_budget_window().await?;
    eventually("the source fails more often than on the bus", || async {
        Ok(stub.hits(&readme_path()) > 8)
    })
    .await?;
    assert_eq!(harness.facts_on(REPOSITORY_FAILED).await?.len(), 0);

    sqlx::query("update knowledge.deferred_deliveries set failing = interval '7 days'")
        .execute(harness.database.database.pool())
        .await?;

    completed(&harness, REPOSITORY_FAILED, 1).await?;
    harness.waiting(0).await?;
    let failed = harness.facts_on(REPOSITORY_FAILED).await?;
    let failed = failed[0].0.payload_as::<RepositoryAnalysisFailed>()?;
    assert_eq!(failed.failure_code, AnalysisFailureCode::SourceUnavailable);
    assert_eq!(provider.answered(), 0);
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}
