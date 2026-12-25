//! A capture by link can bring a post without its text. It hides nothing that an earlier or later
//! capture of the same post brought.

use super::{Fixture, OWNER, TestResult, digest};
use axum::http::StatusCode;
use ratatoskr_event_envelope::EventEnvelope;
use ratatoskr_knowledge::{
    DeferReason, DeferredDeliveries, FamilyPipeline, FamilyPipelineError, NewDeferredDelivery,
    ProviderError, ProviderResponse, ProviderUsage, ScriptedProvider, SearchQuery, search_page,
};
use ratatoskr_social_contracts::SocialSourceSnapshot;
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

const SOURCE: &str = "018f0000-0000-7000-8000-000000000201";
const FIRST: &str = "2026-08-17T10:00:00Z";
const SECOND: &str = "2026-08-17T11:00:00Z";

fn capture(captured_at: &str, text: Option<&str>) -> TestResult<EventEnvelope> {
    let mut source = json!({
        "social_source_id": SOURCE, "platform": "threads", "external_post_id": "C0deShort",
        "owner": OWNER, "captured_at": captured_at,
        "content_digest": digest(if text.is_some() { 'a' } else { 'b' }),
        "acquisition": "sent_link", "saved_authority": "explicit_user_capture",
        "completeness": "complete", "upstream_availability": "available"
    });
    if let (Some(text), Some(source)) = (text, source.as_object_mut()) {
        source.insert("text".to_owned(), text.into());
    }
    let envelope = json!({
        "event_id": Uuid::now_v7(), "event_type": "social.source.updated.v1",
        "occurred_at": captured_at, "producer": "ratatoskr-threads",
        "aggregate_id": format!("social_source:{SOURCE}"),
        "correlation_id": format!("social_source:{SOURCE}"),
        "tenant_id": OWNER, "schema_version": 1, "payload": {"source": source}
    });
    Ok(EventEnvelope::from_json(
        envelope.to_string().into_bytes().as_slice(),
    )?)
}

fn with_text() -> TestResult<EventEnvelope> {
    capture(FIRST, Some("A useful post."))
}

fn grounded() -> ProviderResponse {
    ProviderResponse {
        bytes: json!({
            "summary": "Useful post.", "topics": [],
            "evidence_excerpt": "useful post", "confidence": "grounded"
        })
        .to_string()
        .into_bytes(),
        request_id: None,
        usage: ProviderUsage {
            input_tokens: 10,
            output_tokens: 5,
        },
    }
}

async fn deliver<const N: usize>(
    fixture: &Fixture,
    envelope: &EventEnvelope,
    answers: [Result<ProviderResponse, ProviderError>; N],
) -> TestResult<Result<Option<SocialSourceSnapshot>, FamilyPipelineError>> {
    let provider = ScriptedProvider::new(answers);
    let snapshot =
        serde_json::from_value(envelope.payload.get("source").ok_or("no source")?.clone())?;
    Ok(FamilyPipeline::new(
        &fixture.database.database,
        &provider,
        &fixture.blobs(),
        Duration::from_secs(1),
    )
    .accept_social(envelope, &snapshot, None)
    .await)
}

async fn by_source(fixture: &Fixture) -> TestResult<(StatusCode, Value)> {
    let path =
        format!("/internal/analyses/by-source?tenant={OWNER}&family=social&source_id={SOURCE}");
    fixture.get(&path).await
}

/// Search and the way from the source both lead to the one analysis of the text.
async fn assert_shown(fixture: &Fixture) -> TestResult {
    let id = fixture.output().await?;
    fixture
        .assert_found_by_source(id, "social", SOURCE, "threads post")
        .await?;
    let query = SearchQuery::new(OWNER.to_owned(), "useful", 10, 0)?;
    let page = search_page(fixture.database.database.pool(), &query).await?;
    let found: Vec<Uuid> = page.results.iter().map(|hit| hit.analysis_id).collect();
    assert_eq!(found, [id]);
    Ok(())
}

#[tokio::test]
async fn a_newer_capture_without_a_text_hides_no_analysis() -> TestResult {
    let fixture = Fixture::create().await?;
    deliver(&fixture, &with_text()?, [Ok(grounded())]).await??;
    deliver(&fixture, &capture(SECOND, None)?, []).await??;
    assert_shown(&fixture).await?;
    fixture.database.cleanup().await?;
    Ok(())
}

/// The analysis of the text waits when the capture without a text comes. It still comes, and
/// until then the source says that it waits.
#[tokio::test]
async fn a_newer_capture_without_a_text_stops_no_analysis_that_waits() -> TestResult {
    let fixture = Fixture::create().await?;
    let envelope = with_text()?;
    let refused = deliver(&fixture, &envelope, [Err(ProviderError::BudgetExhausted)]).await?;
    assert!(refused.is_err());
    DeferredDeliveries::new(&fixture.database.database)
        .store(
            &NewDeferredDelivery {
                event_id: envelope.event_id.0,
                family: "social",
                tenant_ref: OWNER,
                source_id: SOURCE,
                archive_id: None,
                operation_id: None,
                work: ratatoskr_knowledge::AnalysisWork::New,
                envelope: b"{}",
            },
            DeferReason::Budget,
            Duration::from_secs(300),
        )
        .await?;
    deliver(&fixture, &capture(SECOND, None)?, []).await??;
    assert_eq!(
        by_source(&fixture).await?,
        (StatusCode::NOT_FOUND, json!({"error": "analysis_waits"}))
    );
    deliver(&fixture, &envelope, [Ok(grounded())]).await??;
    assert_shown(&fixture).await?;
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_text_that_arrives_after_a_newer_capture_without_one_is_analysed() -> TestResult {
    let fixture = Fixture::create().await?;
    deliver(&fixture, &capture(SECOND, None)?, []).await??;
    deliver(&fixture, &with_text()?, [Ok(grounded())]).await??;
    assert_shown(&fixture).await?;
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_post_that_never_had_a_text_has_no_analysis_and_waits_for_none() -> TestResult {
    let fixture = Fixture::create().await?;
    for captured_at in [FIRST, SECOND] {
        deliver(&fixture, &capture(captured_at, None)?, []).await??;
        assert_eq!(
            by_source(&fixture).await?,
            (
                StatusCode::NOT_FOUND,
                json!({"error": "analysis_not_found"})
            )
        );
    }
    fixture.database.cleanup().await?;
    Ok(())
}
