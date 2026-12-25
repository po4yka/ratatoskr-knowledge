//! Embeddings seam boundary tests: wire mapping and budget refusal.

use std::sync::Arc;
use std::time::Duration;

use ratatoskr_knowledge::test_support::{FakeReply, FakeTransport};
use ratatoskr_knowledge::{
    BudgetLedger, BudgetLimits, ControlledEmbeddings, EmbeddingProvider as _, EmbeddingResponse,
    EmbeddingsBackend, EmbeddingsSettings, HttpEmbeddings, ProviderError, ProviderFailureClass,
    ProviderSecret, ProviderUsage, RateLimiter, RetryPolicy, ScriptedEmbeddingProvider,
    ScriptedEmbeddingSuccess, TokenPrices,
};

const CREDENTIAL: &str = "sk-embeddings-LEAKME";
const MODEL: &str = "text-embedding-fake-001";

const SUCCESS_ENVELOPE: &str = r#"{
    "object": "list",
    "model": "text-embedding-fake-001",
    "data": [
        {"object": "embedding", "index": 0, "embedding": [0.25, -0.5, 1.0, -1.0]},
        {"object": "embedding", "index": 1, "embedding": [0.5, 0.5, -0.25, 0.125]}
    ],
    "usage": {"prompt_tokens": 19, "total_tokens": 19},
    "unexpected_top_level": {"nested": true}
}"#;
const RATE_LIMITED_ENVELOPE: &str =
    r#"{"error": {"message": "slow down", "type": "rate_limit_error"}}"#;

#[tokio::test]
async fn openai_and_openrouter_send_one_batch_with_the_dimensions()
-> Result<(), Box<dyn std::error::Error>> {
    for (backend, name) in [
        (EmbeddingsBackend::OpenAi, "openai"),
        (EmbeddingsBackend::OpenRouter, "openrouter"),
    ] {
        let transport = replies(&[(200, SUCCESS_ENVELOPE)]).await?;
        let provider = HttpEmbeddings::new(adapter_settings(backend, MODEL, &transport))?;

        let identity = provider.identity();
        assert_eq!(identity.provider, name);
        assert_eq!(identity.model, MODEL);
        assert_eq!(identity.dimensions, 4);
        assert_eq!(identity.prompt_version, "none.v1");

        let response = provider
            .embed(vec!["first chunk".to_owned(), "second chunk".to_owned()])
            .await?;

        assert_eq!(
            response,
            EmbeddingResponse {
                vectors: vec![vec![0.25, -0.5, 1.0, -1.0], vec![0.5, 0.5, -0.25, 0.125]],
                input_tokens: 19,
            }
        );
        let recorded = transport.recorded()?;
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].path, "/api/v1/embeddings");
        assert_eq!(
            recorded[0].authorization.as_deref(),
            Some(format!("Bearer {CREDENTIAL}").as_str())
        );
        let mut expected = serde_json::json!({
            "model": MODEL,
            "input": ["first chunk", "second chunk"],
            "dimensions": 4,
            "encoding_format": "float",
        });
        if backend == EmbeddingsBackend::OpenRouter {
            expected["provider"] = serde_json::json!({"max_price": {"prompt": 0.02}});
        }
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&recorded[0].body)?,
            expected,
            "the body holds the request and no credential, and only OpenRouter gets a price limit"
        );
    }
    Ok(())
}

#[tokio::test]
async fn gemini_embeds_one_text_for_each_request() -> Result<(), Box<dyn std::error::Error>> {
    let database = ratatoskr_knowledge::test_support::TestDatabase::create().await?;
    let transport = replies(&[
        (
            200,
            r#"{"embedding":{"values":[1.0,0.0,0.0,0.0]},"usageMetadata":{"promptTokenCount":3}}"#,
        ),
        (
            200,
            r#"{"embedding":{"values":[0.0,1.0,0.0,0.0]},"usageMetadata":{"promptTokenCount":5}}"#,
        ),
    ])
    .await?;
    let provider = controlled(
        HttpEmbeddings::new(adapter_settings(
            EmbeddingsBackend::Gemini,
            "gemini-embedding-2",
            &transport,
        ))?,
        &database,
    );
    assert_eq!(provider.identity().provider, "gemini");

    let response = provider
        .embed(vec!["first".to_owned(), "second".to_owned()])
        .await?;

    assert_eq!(
        response,
        EmbeddingResponse {
            vectors: vec![vec![1.0, 0.0, 0.0, 0.0], vec![0.0, 1.0, 0.0, 0.0]],
            input_tokens: 8,
        }
    );
    let recorded = transport.recorded()?;
    assert_eq!(
        recorded.len(),
        2,
        "two texts of one request give one aggregated vector"
    );
    for (request, text) in recorded.iter().zip(["first", "second"]) {
        assert_eq!(
            request.path,
            "/api/v1/models/gemini-embedding-2:embedContent"
        );
        assert_eq!(request.authorization, None);
        assert_eq!(
            request.headers.get("x-goog-api-key").map(String::as_str),
            Some(CREDENTIAL)
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&request.body)?,
            serde_json::json!({
                "content": { "parts": [{ "text": text }] },
                "output_dimensionality": 4,
            })
        );
    }
    let ledger: Vec<(String, i64)> = sqlx::query_as(
        "select provider, input_tokens::bigint from knowledge.provider_usage order by input_tokens",
    )
    .fetch_all(database.database.pool())
    .await?;
    assert_eq!(
        ledger,
        [("gemini".to_owned(), 3), ("gemini".to_owned(), 5)],
        "each request has its own usage row"
    );
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_truncated_gemini_vector_is_stored_with_unit_length()
-> Result<(), Box<dyn std::error::Error>> {
    let transport = replies(&[(200, r#"{"embedding":{"values":[3.0,0.0,4.0,0.0]}}"#)]).await?;
    let provider = HttpEmbeddings::new(adapter_settings(
        EmbeddingsBackend::Gemini,
        "gemini-embedding-001",
        &transport,
    ))?;

    let response = provider.embed(vec!["one text".to_owned()]).await?;

    assert_eq!(response.vectors, [[0.6, 0.0, 0.8, 0.0]]);
    assert!(
        response.input_tokens > 0,
        "an answer without usage is charged by the estimate"
    );
    Ok(())
}

#[tokio::test]
async fn a_long_list_is_split_into_bounded_requests() -> Result<(), Box<dyn std::error::Error>> {
    let database = ratatoskr_knowledge::test_support::TestDatabase::create().await?;
    let answer = |count: usize| {
        let data: Vec<_> = (0..count)
            .map(|index| serde_json::json!({"index": index, "embedding": [1.0, 0.0, 0.0, 0.0]}))
            .collect();
        serde_json::json!({"data": data, "usage": {"prompt_tokens": count}}).to_string()
    };
    let transport = replies(&[(200, &answer(16)), (200, &answer(1))]).await?;
    let provider = controlled(
        HttpEmbeddings::new(adapter_settings(
            EmbeddingsBackend::OpenAi,
            MODEL,
            &transport,
        ))?,
        &database,
    );

    let response = provider.embed(vec!["chunk".to_owned(); 17]).await?;

    assert_eq!(response.vectors.len(), 17);
    assert_eq!(response.input_tokens, 17);
    assert_eq!(transport.request_count()?, 2);
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn an_answer_that_does_not_fit_the_request_is_refused()
-> Result<(), Box<dyn std::error::Error>> {
    for (backend, body) in [
        (EmbeddingsBackend::OpenAi, r#"{"data":[]}"#),
        (
            EmbeddingsBackend::OpenAi,
            r#"{"data":[{"index":1,"embedding":[1.0,0.0,0.0,0.0]}]}"#,
        ),
        (
            EmbeddingsBackend::OpenRouter,
            r#"{"data":[{"index":0,"embedding":[1.0,0.0]}]}"#,
        ),
        (
            EmbeddingsBackend::Gemini,
            r#"{"embedding":{"values":[1.0,0.0]}}"#,
        ),
        (
            EmbeddingsBackend::Gemini,
            r#"{"embedding":{"values":[0.0,0.0,0.0,0.0]}}"#,
        ),
    ] {
        let transport = replies(&[(200, body)]).await?;
        let provider = HttpEmbeddings::new(adapter_settings(backend, MODEL, &transport))?;
        let failure = provider
            .embed(vec!["chunk".to_owned()])
            .await
            .err()
            .ok_or(body)?;
        assert_eq!(
            failure.class,
            ProviderFailureClass::RequestInvalid,
            "{body}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn transport_faults_are_classified() -> Result<(), Box<dyn std::error::Error>> {
    let limited = replies(&[(429, RATE_LIMITED_ENVELOPE)]).await?;
    let provider =
        HttpEmbeddings::new(adapter_settings(EmbeddingsBackend::OpenAi, MODEL, &limited))?;
    let failure = provider
        .embed(vec!["chunk".to_owned()])
        .await
        .err()
        .ok_or("expected a rate-limit failure")?;
    assert_eq!(failure.error, ProviderError::Transient);
    assert_eq!(failure.class, ProviderFailureClass::RateLimited);
    assert_eq!(failure.http_status, Some(429));

    let oversized = FakeTransport::start(vec![FakeReply::oversized(8_192)]).await?;
    let provider = HttpEmbeddings::new(adapter_settings(
        EmbeddingsBackend::OpenAi,
        MODEL,
        &oversized,
    ))?;
    let failure = provider
        .embed(vec!["chunk".to_owned()])
        .await
        .err()
        .ok_or("expected a size failure")?;
    assert_eq!(failure.error, ProviderError::Permanent);
    assert_eq!(failure.class, ProviderFailureClass::SizeLimit);
    assert_eq!(oversized.request_count()?, 1);
    Ok(())
}

/// The log lines of the current thread.
#[derive(Clone, Default)]
struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .map_err(|_| std::io::Error::other("the log lock was poisoned"))?
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Only `OpenRouter` gets a price limit, so only there can the price be the reason for a 404.
#[tokio::test]
async fn a_404_of_openrouter_names_the_price_in_the_log() -> Result<(), Box<dyn std::error::Error>>
{
    for (backend, expected) in [
        (EmbeddingsBackend::OpenRouter, true),
        (EmbeddingsBackend::OpenAi, false),
    ] {
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let transport = replies(&[(404, r#"{"error":{"code":404}}"#)]).await?;
        let provider = HttpEmbeddings::new(adapter_settings(backend, MODEL, &transport))?;

        let failure = provider
            .embed(vec!["chunk".to_owned()])
            .await
            .err()
            .ok_or("expected a refusal")?;

        assert_eq!(failure.class, ProviderFailureClass::ModelUnavailable);
        let bytes = log.0.lock().map_err(|_| "poisoned")?.clone();
        let text = String::from_utf8(bytes)?;
        assert_eq!(
            text.contains("max_input_micro_usd_per_mtoken=20000"),
            expected,
            "{text}"
        );
        assert!(!text.contains("LEAKME"), "no credential");
    }
    Ok(())
}

async fn replies(bodies: &[(u16, &str)]) -> Result<FakeTransport, std::io::Error> {
    FakeTransport::start(
        bodies
            .iter()
            .map(|(status, body)| FakeReply::bytes(*status, body.as_bytes().to_vec()))
            .collect(),
    )
    .await
}

fn controlled(
    provider: HttpEmbeddings,
    database: &ratatoskr_knowledge::test_support::TestDatabase,
) -> ControlledEmbeddings<HttpEmbeddings> {
    ControlledEmbeddings::new(
        provider,
        Arc::new(RateLimiter::new(Duration::ZERO)),
        BudgetLedger::new(database.database.pool().clone()),
        BudgetLimits {
            daily_tokens: u64::MAX,
            monthly_tokens: u64::MAX,
            daily_cost_micro_usd: u64::MAX,
            monthly_cost_micro_usd: u64::MAX,
        },
        TokenPrices {
            input_micro_usd_per_mtoken: 0,
            output_micro_usd_per_mtoken: 0,
        },
    )
}

fn adapter_settings(
    backend: EmbeddingsBackend,
    model: &str,
    transport: &FakeTransport,
) -> EmbeddingsSettings {
    EmbeddingsSettings {
        backend,
        base_url: format!("http://{}/api/v1", transport.local_addr()),
        model: model.to_owned(),
        credential: ProviderSecret::new(CREDENTIAL.to_owned()),
        input_micro_usd_per_mtoken: 20_000,
        dimensions: 4,
        prompt_version: "none.v1".to_owned(),
        max_input_characters: 2_048,
        response_byte_cap: 4_096,
        call_deadline: Duration::from_millis(400),
        connect_timeout: Duration::from_millis(400),
        retry: RetryPolicy::new(1, 0, 0),
    }
}

/// `openrouter` can serve inference and embeddings, and each has its own ceilings.
#[tokio::test]
async fn inference_does_not_spend_the_embeddings_budget() -> Result<(), Box<dyn std::error::Error>>
{
    let database = ratatoskr_knowledge::test_support::TestDatabase::create().await?;
    BudgetLedger::new(database.database.pool().clone())
        .record_usage(
            "openrouter",
            "openai/gpt-oss-20b",
            ProviderUsage {
                input_tokens: 90,
                output_tokens: 10,
            },
            0,
        )
        .await?;
    let transport = replies(&[(
        200,
        r#"{"data":[{"index":0,"embedding":[1.0,0.0,0.0,0.0]}],"usage":{"prompt_tokens":2}}"#,
    )])
    .await?;
    let provider = ControlledEmbeddings::new(
        HttpEmbeddings::new(adapter_settings(
            EmbeddingsBackend::OpenRouter,
            MODEL,
            &transport,
        ))?,
        Arc::new(RateLimiter::new(Duration::ZERO)),
        BudgetLedger::new(database.database.pool().clone()),
        BudgetLimits {
            daily_tokens: 100,
            monthly_tokens: 100,
            daily_cost_micro_usd: u64::MAX,
            monthly_cost_micro_usd: u64::MAX,
        },
        TokenPrices {
            input_micro_usd_per_mtoken: 0,
            output_micro_usd_per_mtoken: 0,
        },
    );

    let response = provider.embed(vec!["chunk".to_owned()]).await?;

    assert_eq!(response.input_tokens, 2);
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn controlled_embeddings_refuses_exhausted_budget() -> Result<(), Box<dyn std::error::Error>>
{
    let database = ratatoskr_knowledge::test_support::TestDatabase::create().await?;
    let ledger = BudgetLedger::new(database.database.pool().clone()).for_embeddings();
    // The wrapper keys spend windows on the inner identity's provider string,
    // and the scripted fake reports "scripted_fake".
    ledger
        .record_usage(
            "scripted_fake",
            "fake_default_v1",
            ProviderUsage {
                input_tokens: 90,
                output_tokens: 10,
            },
            0,
        )
        .await?;
    let inner =
        ScriptedEmbeddingProvider::new(4, [Ok(ScriptedEmbeddingSuccess { input_tokens: 7 })]);
    let probe = inner.clone();
    let controlled = ControlledEmbeddings::new(
        inner,
        Arc::new(RateLimiter::new(Duration::ZERO)),
        ledger,
        BudgetLimits {
            daily_tokens: 100,
            monthly_tokens: u64::MAX - 1,
            daily_cost_micro_usd: u64::MAX - 1,
            monthly_cost_micro_usd: u64::MAX - 1,
        },
        TokenPrices {
            input_micro_usd_per_mtoken: 0,
            output_micro_usd_per_mtoken: 0,
        },
    );

    let failure = controlled
        .embed(vec!["projected chunk text".to_owned()])
        .await
        .err()
        .ok_or("expected budget exhaustion")?;

    assert_eq!(failure.error, ProviderError::BudgetExhausted);
    assert_eq!(failure.class, ProviderFailureClass::BudgetExhausted);
    assert_eq!(controlled.identity().provider, "scripted_fake");
    assert_eq!(
        probe.call_count()?,
        0,
        "an exhausted budget must refuse before any provider call"
    );
    let rows: i64 = sqlx::query_scalar("select count(*) from knowledge.provider_usage")
        .fetch_one(database.database.pool())
        .await?;
    assert_eq!(rows, 1, "a refusal records nothing as usage");

    database.cleanup().await?;
    Ok(())
}
