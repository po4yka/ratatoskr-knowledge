//! An answer that the output bound cut off waits for another setting, names the cause and holds
//! nothing else back.

use std::sync::Arc;
use std::time::Duration;

use ratatoskr_knowledge::test_support::{FakeReply, FakeTransport};
use ratatoskr_knowledge::{Config, ConfigError, IngestProviderMode, RateLimiter};
use ratatoskr_knowledge_service::IngestProvider;

use crate::fixtures::{EVENT_A, EVENT_B, OTHER_OWNER, OWNER, SOCIAL_ANALYSIS};
use crate::harness::{BROKER, Harness};
use crate::ingest_support::{TestResult, eventually};
use crate::log_capture::capture;
use crate::waiting::capture_post;

const CAPTURED_AT: &str = "2026-08-17T10:00:00Z";

fn answer(content: Option<&str>, finish_reason: &str, output_tokens: u32) -> FakeReply {
    let body = serde_json::json!({
        "id": "gen-output-bound",
        "choices": [{
            "finish_reason": finish_reason,
            "message": {"role": "assistant", "content": content},
        }],
        "usage": {
            "prompt_tokens": 20,
            "completion_tokens": output_tokens,
            "completion_tokens_details": {"reasoning_tokens": output_tokens},
        },
    });
    FakeReply::bytes(200, body.to_string().into_bytes())
}

/// The provider settings as the service reads it from its environment.
fn configured(transport: &FakeTransport) -> Result<Config, ConfigError> {
    let base_url = format!("http://{}/api/v1", transport.local_addr());
    let entries = [
        ("API_KEY", "sk-or-v1-LEAKME"),
        ("MODEL", "openai/gpt-oss-20b"),
        ("BASE_URL", &base_url),
        ("INPUT_MICRO_USD_PER_MTOKEN", "10000"),
        ("OUTPUT_MICRO_USD_PER_MTOKEN", "130000"),
        ("REASONING_EFFORT", "low"),
    ]
    .map(|(key, value)| (format!("RATATOSKR__PROVIDER__OPENROUTER__{key}"), value));
    Config::from_environment(entries)
}

/// The provider stopped far below the bound, so the second call of the same delivery goes out at once,
/// and no warning sends the operator to the settings.
#[tokio::test]
async fn an_answer_that_the_provider_cut_early_is_asked_again_at_once() -> TestResult {
    let _serial = BROKER.lock().await;
    let (logs, _guard) = capture();
    let harness = Harness::start_fast().await?;
    let transport = FakeTransport::start(vec![
        answer(Some("{\"summary\": \"cut"), "length", 20),
        answer(Some(SOCIAL_ANALYSIS), "stop", 10),
    ])
    .await?;
    let mut config = harness.config();
    config.ingest.provider_mode = IngestProviderMode::OpenRouter;
    config.limits.provider_max_output_tokens = 77;
    config.provider = configured(&transport)?.provider;
    let limiter = Arc::new(RateLimiter::new(Duration::ZERO));
    let provider = IngestProvider::from_config(&config, &harness.database.database, limiter)?;
    let worker = harness.spawn_with(config, Arc::new(provider));

    capture_post(&harness, EVENT_A, OWNER, CAPTURED_AT, 'a').await?;
    eventually("the post is analysed", || async {
        Ok(harness.search_documents().await? == 1)
    })
    .await?;

    harness.waiting(0).await?;
    let rows: Vec<(i16, Option<String>)> =
        sqlx::query_as("select ordinal, error_class from knowledge.analysis_attempts order by 1")
            .fetch_all(harness.database.database.pool())
            .await?;
    let cut = Some("provider_truncated".to_owned());
    assert_eq!(rows, [(1, cut), (2, None)]);
    assert_eq!(
        logs.lines_containing("cut off"),
        0,
        "no setting is at fault"
    );
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}

/// The provider is built from the environment as in the service. The first post gets an answer whose
/// tokens all went into reasoning. The second one is analysed while the first waits, and the first is
/// asked again only by the next start of the process.
#[tokio::test]
async fn a_cut_off_answer_waits_for_a_new_start_and_blocks_no_other_text() -> TestResult {
    let _serial = BROKER.lock().await;
    let (logs, _guard) = capture();
    let harness = Harness::start_fast().await?;
    let transport = FakeTransport::start(vec![
        answer(None, "length", 77),
        answer(Some(SOCIAL_ANALYSIS), "stop", 10),
        answer(Some(SOCIAL_ANALYSIS), "stop", 10),
    ])
    .await?;
    let mut config = harness.config();
    config.ingest.provider_mode = IngestProviderMode::OpenRouter;
    config.limits.provider_max_output_tokens = 77;
    config.provider = configured(&transport)?.provider;
    let provider = || {
        let limiter = Arc::new(RateLimiter::new(Duration::ZERO));
        IngestProvider::from_config(&config, &harness.database.database, limiter).map(Arc::new)
    };
    let worker = harness.spawn_with(config.clone(), provider()?);

    capture_post(&harness, EVENT_A, OWNER, CAPTURED_AT, 'a').await?;
    harness.waiting(1).await?;
    capture_post(&harness, EVENT_B, OTHER_OWNER, CAPTURED_AT, 'b').await?;
    eventually("another text is analysed meanwhile", || async {
        Ok(harness.search_documents().await? == 1)
    })
    .await?;
    let (reason, tomorrow): (String, bool) = sqlx::query_as(
        "select reason, next_attempt_at = date_trunc('day', now()) + interval '1 day'
         from knowledge.deferred_deliveries",
    )
    .fetch_one(harness.database.database.pool())
    .await?;
    assert_eq!((reason.as_str(), tomorrow), ("output_truncated", true));
    assert_eq!(transport.request_count()?, 2, "no repair and no repeat");
    let attempts: Vec<(String, Option<String>)> = sqlx::query_as(
        "select outcome, error_class from knowledge.analysis_attempts order by created_at",
    )
    .fetch_all(harness.database.database.pool())
    .await?;
    assert_eq!(
        attempts,
        [
            (
                "transient_failure".to_owned(),
                Some("output_truncated".to_owned())
            ),
            ("accepted".to_owned(), None)
        ]
    );
    let used: Vec<(i64, i64)> = sqlx::query_as(
        "select input_tokens, output_tokens from knowledge.provider_usage order by usage_id",
    )
    .fetch_all(harness.database.database.pool())
    .await?;
    assert_eq!(used, [(20, 77), (20, 10)], "the actual tokens are counted");

    worker.stop().await?;
    let worker = harness.spawn_with(config.clone(), provider()?);
    eventually("the first text is analysed after a new start", || async {
        Ok(harness.search_documents().await? == 2)
    })
    .await?;
    harness.waiting(0).await?;
    for request in transport.recorded()? {
        let body: serde_json::Value = serde_json::from_slice(&request.body)?;
        assert_eq!(
            body["reasoning"],
            serde_json::json!({"effort": "low", "exclude": true})
        );
    }

    let text = logs.text();
    let warnings: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("WARN") && line.contains("cut off"))
        .collect();
    assert_eq!(warnings.len(), 1, "{text}");
    for fact in [
        "openai/gpt-oss-20b",
        "max_output_tokens=77",
        "reasoning_effort=\"low\"",
        "RATATOSKR__LIMITS__PROVIDER_MAX_OUTPUT_TOKENS",
        "RATATOSKR__PROVIDER__OPENROUTER__REASONING_EFFORT",
    ] {
        assert!(warnings[0].contains(fact), "{fact}: {}", warnings[0]);
    }
    assert_eq!(logs.lines_containing("LEAKME"), 0, "no credential");
    assert_eq!(logs.lines_containing("A useful post"), 0, "no content");
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}
