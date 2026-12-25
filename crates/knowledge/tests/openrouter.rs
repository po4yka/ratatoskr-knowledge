//! `OpenRouter` wire-format contract tests against recorded fixtures.

use std::time::Duration;

use ratatoskr_knowledge::test_support::{FakeReply, FakeTransport};
use ratatoskr_knowledge::{
    GenerationRequest, LlmProvider as _, OpenRouterProvider, OpenRouterSettings,
    OpenRouterWireError, ProviderError, ProviderFailureClass, ProviderSecret, RateLimiter,
    RetryPolicy, TokenPrices, archive_analysis_schema, archive_project_analysis_schema,
    article_analysis_schema, channel_recap_model_output_schema, chat_completion_body,
    classify_error, note_analysis_schema, parse_success_envelope, repository_analysis_schema,
    social_analysis_schema,
};
use serde_json::json;

const CREDENTIAL: &str = "sk-or-v1-LEAKME";

const PRICES: TokenPrices = TokenPrices {
    input_micro_usd_per_mtoken: 30_000,
    output_micro_usd_per_mtoken: 130_000,
};

const SUCCESS_ENVELOPE: &str = include_str!("fixtures/openrouter/success.json");
const RATE_LIMITED_ENVELOPE: &str = include_str!("fixtures/openrouter/rate_limited.json");
const SERVER_ERROR_ENVELOPE: &str = include_str!("fixtures/openrouter/server_error.json");
const AUTH_ERROR_ENVELOPE: &str = include_str!("fixtures/openrouter/auth_error.json");
const BAD_REQUEST_ENVELOPE: &str = include_str!("fixtures/openrouter/bad_request.json");

#[test]
fn request_body_maps_separated_fields_and_carries_no_credential()
-> Result<(), Box<dyn std::error::Error>> {
    let request = GenerationRequest {
        prompt_version: "article_prompt_v1".to_owned(),
        system_policy: "fixed policy".to_owned(),
        task_instruction: "fixed task".to_owned(),
        output_schema: json!({"type": "object"}),
        source_content: "block 0 paragraph: \"Evidence.\"".to_owned(),
        work: ratatoskr_knowledge::AnalysisWork::New,
    };

    let body = chat_completion_body("openai/gpt-oss-20b", &request, 2_048, PRICES, None)?;
    let replay = chat_completion_body("openai/gpt-oss-20b", &request, 2_048, PRICES, None)?;

    assert_eq!(body["model"], "openai/gpt-oss-20b");
    assert_eq!(body["max_tokens"], 2_048);
    assert!(body.get("reasoning").is_none(), "the model decides");
    assert_eq!(body["response_format"]["type"], "json_schema");
    assert_eq!(body["response_format"]["json_schema"]["strict"], true);
    let messages = body["messages"]
        .as_array()
        .ok_or("messages must be an array")?;
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0]["role"], "system");
    assert_eq!(messages[0]["content"], "fixed policy");
    assert_eq!(messages[1]["role"], "user");
    let user = messages[1]["content"]
        .as_str()
        .ok_or("user content must be a string")?;
    assert!(user.contains("fixed task"));
    assert!(user.contains("\"type\":\"object\""));
    assert!(user.contains("untrusted evidence"));
    assert!(user.contains(r#"block 0 paragraph: "Evidence.""#));

    let serialized = body.to_string();
    assert!(!serialized.contains(CREDENTIAL));
    assert_eq!(body, replay);
    Ok(())
}

/// `OpenRouter` takes US dollars for one million tokens. The text of the number is what it reads, so
/// the text must be the configured price and not a value above it.
#[test]
fn request_body_limits_the_price_of_the_provider_to_the_configured_prices()
-> Result<(), Box<dyn std::error::Error>> {
    for (input, output, expected) in [
        (0, 0, r#"{"completion":0.0,"prompt":0.0}"#),
        (1, 10_000, r#"{"completion":0.01,"prompt":1e-6}"#),
        (30_000, 130_000, r#"{"completion":0.13,"prompt":0.03}"#),
        (
            2_500_000,
            10_000_001,
            r#"{"completion":10.000001,"prompt":2.5}"#,
        ),
    ] {
        let prices = TokenPrices {
            input_micro_usd_per_mtoken: input,
            output_micro_usd_per_mtoken: output,
        };
        let body = chat_completion_body("openai/gpt-oss-20b", &sample_request(), 16, prices, None)?;
        assert_eq!(body["provider"]["max_price"].to_string(), expected);
    }
    Ok(())
}

/// Strict mode refuses a schema with an open object, an optional property or an unknown keyword.
#[test]
fn every_family_sends_a_schema_that_strict_mode_takes() -> Result<(), Box<dyn std::error::Error>> {
    for (name, output_schema) in [
        ("ArticleAnalysis", article_analysis_schema()?),
        ("RepositoryAnalysis", repository_analysis_schema()?),
        ("SocialAnalysis", social_analysis_schema()?),
        ("ArchiveAnalysis", archive_analysis_schema()?),
        ("ArchiveProjectAnalysis", archive_project_analysis_schema()?),
        ("NoteAnalysis", note_analysis_schema()?),
        (
            "ChannelRecapModelOutput",
            channel_recap_model_output_schema()?,
        ),
    ] {
        let in_the_prompt = output_schema.to_string();
        let request = GenerationRequest {
            output_schema,
            ..sample_request()
        };
        let body = chat_completion_body("a/model", &request, 16, PRICES, None)?;

        let format = &body["response_format"]["json_schema"];
        assert_eq!(format["name"], name);
        assert_strict(&format["schema"], name);
        let user = body["messages"][1]["content"].as_str().ok_or("no text")?;
        assert!(user.contains(&in_the_prompt), "{name}: the prompt changed");
        if name == "RepositoryAnalysis" {
            let evidence = &format["schema"]["$defs"]["RepositoryReadmeEvidence"];
            assert_eq!(evidence["enum"], json!(["present", "absent"]));
        }
    }
    Ok(())
}

#[expect(clippy::expect_used, reason = "a missing member fails the test")]
fn assert_strict(schema: &serde_json::Value, path: &str) {
    let node = schema.as_object().expect(path);
    for keyword in node.keys() {
        assert!(
            [
                "$defs",
                "$ref",
                "additionalProperties",
                "description",
                "enum",
                "items",
                "maxItems",
                "maxLength",
                "minItems",
                "minLength",
                "minimum",
                "properties",
                "required",
                "title",
                "type",
            ]
            .contains(&keyword.as_str()),
            "{path}: {keyword}"
        );
    }
    if node.contains_key("$ref") {
        assert_eq!(node.len(), 1, "{path}: nothing stands beside a reference");
    }
    if let Some(properties) = schema["properties"].as_object() {
        assert_eq!(schema["additionalProperties"], false, "{path}");
        let required = schema["required"].as_array().expect(path);
        for (name, property) in properties {
            assert!(required.contains(&json!(name)), "{path}.{name}");
            assert_strict(property, &format!("{path}.{name}"));
        }
    }
    for (name, definition) in schema["$defs"].as_object().into_iter().flatten() {
        assert_strict(definition, name);
    }
    if let Some(items) = node.get("items") {
        assert_strict(items, &format!("{path}[]"));
    }
}

/// A provider can stop far below the bound. No setting fixes that, and another try can.
#[tokio::test]
async fn an_answer_cut_far_below_the_bound_is_a_transient_fault_of_the_provider()
-> Result<(), Box<dyn std::error::Error>> {
    // The bound of these settings is 256.
    for (tokens, error, class) in [
        (json!(66), ProviderError::Transient, "provider_truncated"),
        (json!(230), ProviderError::Transient, "provider_truncated"),
        (
            json!(231),
            ProviderError::OutputTruncated,
            "output_truncated",
        ),
        (
            json!(256),
            ProviderError::OutputTruncated,
            "output_truncated",
        ),
        (
            json!(null),
            ProviderError::OutputTruncated,
            "output_truncated",
        ),
    ] {
        let envelope = json!({
            "id": "gen-cut",
            "choices": [{"finish_reason": "length", "message": {"content": "{\"summary\""}}],
            "usage": {"prompt_tokens": 20, "completion_tokens": tokens},
        });
        let reply = FakeReply::bytes(200, envelope.to_string().into_bytes());
        let transport = FakeTransport::start(vec![reply]).await?;
        let mut settings = adapter_settings(transport.local_addr(), 400);
        settings.max_output_tokens = 256;
        let provider = OpenRouterProvider::new(settings)?;

        let failure = provider.generate_json(sample_request()).await.err();

        let failure = failure.ok_or("a cut answer is no answer")?;
        assert_eq!(
            (failure.error, failure.class.as_str()),
            (error, class),
            "{tokens}"
        );
        assert_eq!(
            failure.usage.map(|usage| usage.output_tokens),
            tokens.as_u64()
        );
        assert_eq!(
            transport.request_count()?,
            1,
            "a billed call is not repeated here"
        );
    }
    Ok(())
}

/// The reasoning counts against the output bound, so an answer can end at it with any content.
#[test]
fn an_answer_that_ended_at_the_output_bound_is_told_apart_whatever_it_holds()
-> Result<(), Box<dyn std::error::Error>> {
    for content in [
        json!(null),
        json!(""),
        json!("{\"summary\": \"cut"),
        json!("{}"),
    ] {
        for (usage, expected) in [
            (
                json!({"prompt_tokens": 20, "completion_tokens": 16}),
                Some(16),
            ),
            (json!(null), None),
        ] {
            let envelope = json!({
                "id": "gen-cut",
                "choices": [{"finish_reason": "length", "message": {"content": content}}],
                "usage": usage,
            });
            let Err(OpenRouterWireError::OutputTruncated { usage }) =
                parse_success_envelope(envelope.to_string().as_bytes())
            else {
                return Err(format!("not cut off: {envelope}").into());
            };
            assert_eq!(usage.map(|usage| usage.output_tokens), expected);
        }
    }
    Ok(())
}

#[test]
fn success_fixture_parses_content_usage_and_request_identity()
-> Result<(), Box<dyn std::error::Error>> {
    let response = parse_success_envelope(SUCCESS_ENVELOPE.as_bytes())?;

    assert_eq!(
        response.bytes,
        br#"{"summary":"A grounded summary.","key_points":[{"text":"Evidence exists.","source_block_indexes":[0]}]}"#
    );
    assert_eq!(
        response.request_id.as_deref(),
        Some("gen-1755858000-recorded000000001")
    );
    assert_eq!(response.usage.input_tokens, 57);
    assert_eq!(response.usage.output_tokens, 40);
    Ok(())
}

#[test]
fn recorded_error_envelopes_classify_transient_and_permanent()
-> Result<(), Box<dyn std::error::Error>> {
    for (envelope, expected_status, expected_error, expected_class) in [
        (
            RATE_LIMITED_ENVELOPE,
            429_u16,
            ProviderError::Transient,
            ProviderFailureClass::RateLimited,
        ),
        (
            SERVER_ERROR_ENVELOPE,
            502,
            ProviderError::Transient,
            ProviderFailureClass::ServerError,
        ),
        (
            AUTH_ERROR_ENVELOPE,
            401,
            ProviderError::OperatorAction,
            ProviderFailureClass::AuthError,
        ),
        (
            BAD_REQUEST_ENVELOPE,
            400,
            ProviderError::Permanent,
            ProviderFailureClass::RequestInvalid,
        ),
    ] {
        let parsed: serde_json::Value = serde_json::from_str(envelope)?;
        assert!(
            parsed
                .get("error")
                .and_then(serde_json::Value::as_object)
                .is_some(),
            "recorded fixture must carry an error envelope object"
        );
        let failure = classify_error(expected_status);
        assert_eq!(failure.error, expected_error);
        assert_eq!(failure.class, expected_class);
        assert_eq!(failure.http_status, Some(expected_status));
    }
    Ok(())
}

/// XR-021 CONTRACTS.md R5-08 rule 1: a rejected credential, an empty balance and a withdrawn
/// model are fixed by an operator, so they are waited out; a malformed request is not.
#[test]
fn operator_fixable_statuses_are_classified_apart_from_malformed_requests() {
    for (status, expected_error, expected_class) in [
        (
            401_u16,
            ProviderError::OperatorAction,
            ProviderFailureClass::AuthError,
        ),
        (
            403,
            ProviderError::OperatorAction,
            ProviderFailureClass::AuthError,
        ),
        (
            402,
            ProviderError::OperatorAction,
            ProviderFailureClass::PaymentRequired,
        ),
        (
            404,
            ProviderError::OperatorAction,
            ProviderFailureClass::ModelUnavailable,
        ),
        (
            400,
            ProviderError::Permanent,
            ProviderFailureClass::RequestInvalid,
        ),
        (
            422,
            ProviderError::Permanent,
            ProviderFailureClass::RequestInvalid,
        ),
        (
            409,
            ProviderError::Permanent,
            ProviderFailureClass::RequestInvalid,
        ),
        (408, ProviderError::Transient, ProviderFailureClass::Timeout),
        (
            429,
            ProviderError::Transient,
            ProviderFailureClass::RateLimited,
        ),
        (
            500,
            ProviderError::Transient,
            ProviderFailureClass::ServerError,
        ),
        (
            503,
            ProviderError::Transient,
            ProviderFailureClass::ServerError,
        ),
    ] {
        let failure = classify_error(status);
        assert_eq!(failure.error, expected_error, "status {status}");
        assert_eq!(failure.class, expected_class, "status {status}");
        assert_eq!(failure.http_status, Some(status));
        assert_eq!(
            failure.is_recoverable(),
            expected_error != ProviderError::Permanent,
            "status {status}"
        );
        assert!(
            !failure.is_transient() || expected_error == ProviderError::Transient,
            "only a transient failure is retried inside one drive"
        );
    }
    assert!(!ProviderError::OperatorAction.is_permanent());
    assert!(ProviderError::Permanent.is_permanent());
    assert_eq!(
        ProviderFailureClass::PaymentRequired.as_str(),
        "payment_required"
    );
    assert_eq!(
        ProviderFailureClass::ModelUnavailable.as_str(),
        "model_unavailable"
    );
}

/// The adapter answers an operator-fixable status with one request: a second call in the same
/// drive would be refused the same way.
#[tokio::test]
async fn an_operator_fixable_status_over_transport_is_not_retried()
-> Result<(), Box<dyn std::error::Error>> {
    for (status, class) in [
        (401_u16, ProviderFailureClass::AuthError),
        (402, ProviderFailureClass::PaymentRequired),
        (403, ProviderFailureClass::AuthError),
        (404, ProviderFailureClass::ModelUnavailable),
    ] {
        let transport = FakeTransport::start(vec![FakeReply::bytes(
            status,
            AUTH_ERROR_ENVELOPE.as_bytes().to_vec(),
        )])
        .await?;
        let provider = OpenRouterProvider::new(adapter_settings(transport.local_addr(), 400))?;

        let failure = provider
            .generate_json(sample_request())
            .await
            .err()
            .ok_or("expected an operator-fixable failure")?;

        assert_eq!(failure.error, ProviderError::OperatorAction, "{status}");
        assert_eq!(failure.class, class, "{status}");
        assert_eq!(failure.http_status, Some(status));
        assert_eq!(transport.request_count()?, 1, "{status}");
    }
    Ok(())
}

#[test]
fn adapter_identity_names_provider_and_model() -> Result<(), Box<dyn std::error::Error>> {
    let transport_address = "127.0.0.1:1".parse()?;
    let provider = OpenRouterProvider::new(adapter_settings(transport_address, 400))?;

    let identity = provider.identity();
    assert_eq!(identity.provider, "openrouter");
    assert_eq!(identity.model, "openai/gpt-oss-20b");
    Ok(())
}

#[tokio::test]
async fn success_over_transport_returns_content_and_records_credential_header()
-> Result<(), Box<dyn std::error::Error>> {
    let transport = FakeTransport::start(vec![FakeReply::bytes(
        200,
        SUCCESS_ENVELOPE.as_bytes().to_vec(),
    )])
    .await?;
    let provider = OpenRouterProvider::new(adapter_settings(transport.local_addr(), 400))?;

    let response = provider.generate_json(sample_request()).await?;

    assert_eq!(
        response.request_id.as_deref(),
        Some("gen-1755858000-recorded000000001")
    );
    assert_eq!(transport.request_count()?, 1);
    let recorded = transport.recorded()?;
    assert_eq!(recorded[0].path, "/api/v1/chat/completions");
    let expected_authorization = format!("Bearer {CREDENTIAL}");
    assert_eq!(
        recorded[0].authorization.as_deref(),
        Some(expected_authorization.as_str())
    );
    assert!(recorded[0].body_bytes > 0);
    Ok(())
}

#[tokio::test]
async fn oversized_body_fails_without_buffering_past_cap() -> Result<(), Box<dyn std::error::Error>>
{
    let transport = FakeTransport::start(vec![FakeReply::oversized(8_192)]).await?;
    let provider = OpenRouterProvider::new(adapter_settings(transport.local_addr(), 400))?;

    let failure = provider
        .generate_json(sample_request())
        .await
        .err()
        .ok_or("expected a size failure")?;

    assert_eq!(failure.error, ProviderError::Permanent);
    assert_eq!(failure.class, ProviderFailureClass::SizeLimit);
    assert_eq!(transport.request_count()?, 1);
    Ok(())
}

#[tokio::test]
async fn stalled_response_hits_deadline_as_transient_timeout()
-> Result<(), Box<dyn std::error::Error>> {
    let transport = FakeTransport::start(vec![FakeReply::stall()]).await?;
    let provider = OpenRouterProvider::new(adapter_settings(transport.local_addr(), 200))?;

    let failure = provider
        .generate_json(sample_request())
        .await
        .err()
        .ok_or("expected a timeout failure")?;

    assert_eq!(failure.error, ProviderError::Transient);
    assert_eq!(failure.class, ProviderFailureClass::Timeout);
    assert_eq!(failure.http_status, None);
    Ok(())
}

#[tokio::test]
async fn transient_faults_retry_with_jitter_inside_bounds() -> Result<(), Box<dyn std::error::Error>>
{
    let transport = FakeTransport::start(vec![
        FakeReply::bytes(502, SERVER_ERROR_ENVELOPE.as_bytes().to_vec()),
        FakeReply::bytes(200, SUCCESS_ENVELOPE.as_bytes().to_vec()),
    ])
    .await?;
    let provider = OpenRouterProvider::new(adapter_settings(transport.local_addr(), 400))?;

    let response = provider.generate_json(sample_request()).await?;

    assert_eq!(response.usage.input_tokens, 57);
    assert_eq!(transport.request_count()?, 2);
    Ok(())
}

#[tokio::test]
async fn authentication_failure_does_not_retry() -> Result<(), Box<dyn std::error::Error>> {
    let transport = FakeTransport::start(vec![FakeReply::bytes(
        401,
        AUTH_ERROR_ENVELOPE.as_bytes().to_vec(),
    )])
    .await?;
    let provider = OpenRouterProvider::new(adapter_settings(transport.local_addr(), 400))?;

    let failure = provider
        .generate_json(sample_request())
        .await
        .err()
        .ok_or("expected an authentication failure")?;

    assert_eq!(failure.error, ProviderError::OperatorAction);
    assert_eq!(failure.class, ProviderFailureClass::AuthError);
    assert_eq!(failure.http_status, Some(401));
    assert_eq!(transport.request_count()?, 1);
    Ok(())
}

fn adapter_settings(address: std::net::SocketAddr, deadline_millis: u64) -> OpenRouterSettings {
    OpenRouterSettings {
        base_url: format!("http://{address}/api/v1"),
        model: "openai/gpt-oss-20b".to_owned(),
        credential: ProviderSecret::new(CREDENTIAL.to_owned()),
        max_output_tokens: 2_048,
        prices: PRICES,
        reasoning_effort: None,
        response_byte_cap: 4_096,
        call_deadline: Duration::from_millis(deadline_millis),
        connect_timeout: Duration::from_millis(deadline_millis),
        retry: RetryPolicy::new(3, 0, 0),
    }
}

fn sample_request() -> GenerationRequest {
    GenerationRequest {
        prompt_version: "article_prompt_v1".to_owned(),
        system_policy: "fixed policy".to_owned(),
        task_instruction: "fixed task".to_owned(),
        output_schema: json!({"type": "object"}),
        source_content: "block 0 paragraph: \"Evidence.\"".to_owned(),
        work: ratatoskr_knowledge::AnalysisWork::New,
    }
}

#[tokio::test]
async fn ordinary_logs_carry_no_credential_or_content() -> Result<(), Box<dyn std::error::Error>> {
    static CAPTURE: std::sync::Mutex<Vec<u8>> = std::sync::Mutex::new(Vec::new());
    static INIT: std::sync::Once = std::sync::Once::new();
    struct SharedWriter;

    impl<'writer> tracing_subscriber::fmt::MakeWriter<'writer> for SharedWriter {
        type Writer = SharedWriter;

        fn make_writer(&'writer self) -> Self::Writer {
            SharedWriter
        }
    }

    impl std::io::Write for SharedWriter {
        fn write(&mut self, buffer: &[u8]) -> Result<usize, std::io::Error> {
            let mut bytes = CAPTURE
                .lock()
                .map_err(|_| std::io::Error::other("log capture lock was poisoned"))?;
            std::io::Write::write(bytes.by_ref(), buffer)
        }

        fn flush(&mut self) -> Result<(), std::io::Error> {
            Ok(())
        }
    }

    INIT.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(SharedWriter)
            .finish();
        let _ignored = tracing::subscriber::set_global_default(subscriber);
    });

    let transport = FakeTransport::start(vec![FakeReply::bytes(
        200,
        SUCCESS_ENVELOPE.as_bytes().to_vec(),
    )])
    .await?;
    let database = ratatoskr_knowledge::test_support::TestDatabase::create().await?;
    let settings = OpenRouterSettings {
        credential: ProviderSecret::new(CREDENTIAL.to_owned()),
        ..adapter_settings(transport.local_addr(), 400)
    };
    let inner = OpenRouterProvider::new(settings)?;
    let provider = ratatoskr_knowledge::ControlledProvider::new(
        inner,
        std::sync::Arc::new(RateLimiter::new(Duration::ZERO)),
        ratatoskr_knowledge::BudgetLedger::new(database.database.pool().clone()),
        ratatoskr_knowledge::SpendControls {
            limits: ratatoskr_knowledge::BudgetLimits {
                daily_tokens: u64::MAX - 1,
                monthly_tokens: u64::MAX - 1,
                daily_cost_micro_usd: u64::MAX - 1,
                monthly_cost_micro_usd: u64::MAX - 1,
            },
            archive_limits: ratatoskr_knowledge::BudgetLimits {
                daily_tokens: u64::MAX - 1,
                monthly_tokens: u64::MAX - 1,
                daily_cost_micro_usd: u64::MAX - 1,
                monthly_cost_micro_usd: u64::MAX - 1,
            },
            prices: ratatoskr_knowledge::TokenPrices {
                input_micro_usd_per_mtoken: 0,
                output_micro_usd_per_mtoken: 0,
            },
            max_output_tokens: 16,
        },
    );
    let marked_request = GenerationRequest {
        source_content: "block 0 paragraph: \"SOURCE-LEAKME\"".to_owned(),
        ..sample_request()
    };

    let response = provider.generate_json(marked_request).await?;
    assert_eq!(response.usage.input_tokens, 57);
    let captured = String::from_utf8(
        CAPTURE
            .lock()
            .map_err(|_| std::io::Error::other("log capture lock was poisoned"))?
            .clone(),
    )?;

    assert!(!captured.contains("LEAKME"));
    assert!(
        !captured.contains("A grounded summary"),
        "response text must stay out of ordinary logs"
    );
    assert!(
        captured.contains("provider_call") && captured.contains("openrouter"),
        "bounded facts must be present"
    );
    Ok(())
}
