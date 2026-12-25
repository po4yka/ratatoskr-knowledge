//! The configured price is also the most that `OpenRouter` may charge, and work waits while no provider
//! is that cheap.

use std::sync::Arc;
use std::time::Duration;

use ratatoskr_knowledge::test_support::{FakeReply, FakeTransport};
use ratatoskr_knowledge::{Config, IngestProviderMode, RateLimiter};
use ratatoskr_knowledge_service::{IngestFamily, IngestProvider};

use crate::fixtures::{CAPTURED, EVENT_A, OWNER, SOCIAL_ANALYSIS, envelope, social_payload};
use crate::harness::{BROKER, Harness};
use crate::ingest_support::{TestResult, eventually};
use crate::log_capture::capture;
use crate::redelivery::assert_waited;

/// The provider is built from the configuration as in the service, so the prices of the ledger are
/// the prices that the request carries.
#[tokio::test]
async fn work_waits_while_no_provider_is_within_the_configured_price() -> TestResult {
    let _serial = BROKER.lock().await;
    let (logs, _guard) = capture();
    let harness = Harness::start_fast().await?;
    let refusal = r#"{"error":{"code":404,"message":"No allowed providers are available"}}"#;
    let answer = serde_json::json!({
        "id": "gen-price-limit",
        "choices": [{"message": {"role": "assistant", "content": SOCIAL_ANALYSIS}}],
        "usage": {"prompt_tokens": 20, "completion_tokens": 10},
    });
    let transport = FakeTransport::start(vec![
        FakeReply::bytes(404, refusal.as_bytes().to_vec()),
        FakeReply::bytes(200, answer.to_string().into_bytes()),
    ])
    .await?;
    let mut config = harness.config();
    config.ingest.provider_mode = IngestProviderMode::OpenRouter;
    config.provider = Config::from_environment(
        [
            ("API_KEY", "sk-or-v1-LEAKME"),
            ("MODEL", "openai/gpt-oss-20b"),
            (
                "BASE_URL",
                &format!("http://{}/api/v1", transport.local_addr()),
            ),
            ("INPUT_MICRO_USD_PER_MTOKEN", "10000"),
            ("OUTPUT_MICRO_USD_PER_MTOKEN", "130000"),
        ]
        .map(|(key, value)| {
            (
                format!("RATATOSKR__PROVIDER__OPENROUTER__{key}"),
                value.to_owned(),
            )
        }),
    )?
    .provider;
    let limiter = Arc::new(RateLimiter::new(Duration::ZERO));
    let provider = IngestProvider::from_config(&config, &harness.database.database, limiter)?;
    let worker = harness.spawn_with(config, Arc::new(provider));

    let post = social_payload("2026-08-17T10:00:00Z")?;
    let bytes = envelope(EVENT_A, CAPTURED, "ratatoskr-x", Some(OWNER), &post);
    harness
        .publish("evt.social.source.captured.v1", EVENT_A, bytes)
        .await?;
    eventually(
        "the post is analysed once a provider is cheap enough",
        || async { Ok(harness.search_documents().await? == 1) },
    )
    .await?;
    harness.settled(IngestFamily::Social, 1).await?;
    harness.waiting(0).await?;

    let requests = transport.recorded()?;
    assert_eq!(requests.len(), 2, "one refusal, one answer");
    for request in requests {
        let body: serde_json::Value = serde_json::from_slice(&request.body)?;
        assert_eq!(
            body["provider"],
            serde_json::json!({"max_price": {"prompt": 0.01, "completion": 0.13}})
        );
    }
    assert_waited(&logs, IngestFamily::Social);
    let text = logs.text();
    let hint = text
        .lines()
        .find(|line| line.contains("no provider serves the model at the configured price"))
        .ok_or("the log must name the price as a possible reason")?;
    assert!(
        hint.contains("max_input_micro_usd_per_mtoken=10000"),
        "{hint}"
    );
    assert!(
        hint.contains("max_output_micro_usd_per_mtoken=130000"),
        "{hint}"
    );
    assert_eq!(logs.lines_containing("LEAKME"), 0, "no credential");
    assert_eq!(logs.lines_containing("A useful post"), 0, "no content");
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}
