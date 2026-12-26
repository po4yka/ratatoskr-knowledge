//! The route that says what the paid models cost, over a real ledger.

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt as _;
use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::{Config, ModelUsage};
use ratatoskr_knowledge_service::model_usage_router;
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt as _;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PAID: [(&str, &str); 14] = [
    ("RATATOSKR__INGEST__ENABLED", "true"),
    (
        "RATATOSKR__INGEST__GITHUB_README_SERVICE_SECRET",
        "test-only",
    ),
    ("RATATOSKR__PROVIDER__OPENROUTER__API_KEY", "test-only"),
    ("RATATOSKR__PROVIDER__OPENROUTER__MODEL", "vendor/model"),
    (
        "RATATOSKR__PROVIDER__OPENROUTER__INPUT_MICRO_USD_PER_MTOKEN",
        "100000",
    ),
    (
        "RATATOSKR__PROVIDER__OPENROUTER__OUTPUT_MICRO_USD_PER_MTOKEN",
        "400000",
    ),
    ("RATATOSKR__PROVIDER__EMBEDDINGS__PROVIDER", "openrouter"),
    ("RATATOSKR__PROVIDER__EMBEDDINGS__API_KEY", "test-only"),
    ("RATATOSKR__PROVIDER__EMBEDDINGS__MODEL", "vendor/embed"),
    (
        "RATATOSKR__PROVIDER__EMBEDDINGS__INPUT_MICRO_USD_PER_MTOKEN",
        "10000",
    ),
    ("RATATOSKR__LIMITS__PROVIDER_DAILY_TOKEN_BUDGET", "1000"),
    ("RATATOSKR__LIMITS__PROVIDER_MONTHLY_TOKEN_BUDGET", "9000"),
    ("RATATOSKR__LIMITS__ARCHIVE_DAILY_COST_MICRO_USD", "77"),
    ("RATATOSKR__LIMITS__EMBEDDINGS_MONTHLY_TOKEN_BUDGET", "555"),
];

async fn get(
    database: &TestDatabase,
    config: &Config,
    query: &str,
) -> TestResult<(StatusCode, Value)> {
    let app = model_usage_router(ModelUsage::new(database.database.clone(), config));
    let request = Request::builder()
        .uri(format!("/internal/model-usage{query}"))
        .body(Body::empty())?;
    let response = app.oneshot(request).await?;
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let status = response.status();
    let body = response.into_body().collect().await?.to_bytes();
    Ok((status, serde_json::from_slice(&body)?))
}

async fn report(database: &TestDatabase, config: &Config, query: &str) -> TestResult<Value> {
    let (status, body) = get(database, config, query).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    Ok(body)
}

/// One ledger row, `at` being an SQL expression for its time.
struct Call(&'static str, &'static str, &'static str, i64, i64, i64);

async fn record(pool: &PgPool, at: &'static str, call: Call) -> TestResult {
    let Call(purpose, provider, model, input, output, cost) = call;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "insert into knowledge.provider_usage
             (usage_id, purpose, provider, model, input_tokens, output_tokens,
              estimated_cost_micro_usd, recorded_at)
         values ($1, $2, $3, $4, $5, $6, $7, {at})"
    )))
    .bind(Uuid::now_v7())
    .bind(purpose)
    .bind(provider)
    .bind(model)
    .bind(input)
    .bind(output)
    .bind(cost)
    .execute(pool)
    .await?;
    Ok(())
}

async fn wait(pool: &PgPool, work: &str, reason: &str) -> TestResult {
    sqlx::query(
        "insert into knowledge.deferred_deliveries
             (event_id, family, tenant_ref, source_id, envelope, reason, work, next_attempt_at)
         values ($1, 'documents', 'user:a', 's', ''::bytea, $2, $3, now())",
    )
    .bind(Uuid::now_v7())
    .bind(reason)
    .bind(work)
    .execute(pool)
    .await?;
    Ok(())
}

fn limit<'a>(report: &'a Value, name: &str) -> &'a Value {
    report["limits"]
        .as_array()
        .and_then(|limits| limits.iter().find(|limit| limit["limit"] == name))
        .unwrap_or(&Value::Null)
}

#[tokio::test]
async fn each_limit_shows_its_own_use_ceilings_and_waiting_work() -> TestResult {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let config = Config::from_environment(PAID)?;
    let new = |tokens| Call("inference", "openrouter", "vendor/model", tokens, 5, 40);
    record(pool, "now()", new(100)).await?;
    // The start of the month is an earlier day of it, or the current day on the first.
    record(pool, "date_trunc('month', now())", new(200)).await?;
    record(
        pool,
        "date_trunc('month', now()) - interval '1 second'",
        new(4_000),
    )
    .await?;
    record(
        pool,
        "now()",
        Call("archive", "openrouter", "vendor/model", 7, 1, 9),
    )
    .await?;
    // The ceiling counts the configured provider only, and so does its view.
    record(
        pool,
        "now()",
        Call("embeddings", "openai", "old/embed", 50, 0, 6),
    )
    .await?;
    for (work, reason) in [
        ("new", "budget"),
        ("new", "budget"),
        ("new", "operator"),
        ("archive", "budget"),
        ("archive", "failure"),
    ] {
        wait(pool, work, reason).await?;
    }
    let (first, day_end, month_end): (bool, i64, i64) = sqlx::query_as(
        "select date_trunc('day', now()) = date_trunc('month', now()),
                extract(epoch from date_trunc('day', now()) + interval '1 day')::bigint,
                extract(epoch from date_trunc('month', now()) + interval '1 month')::bigint",
    )
    .fetch_one(pool)
    .await?;

    let body = report(&database, &config, "").await?;

    let new_work = limit(&body, "new_work");
    assert_eq!(new_work["purposes"], json!(["inference", "question"]));
    assert_eq!(new_work["provider"], "openrouter");
    assert_eq!(new_work["model"], "vendor/model");
    assert_eq!(new_work["waiting"], 2);
    assert_eq!(
        new_work["day"]["used_tokens"],
        if first { 310 } else { 105 }
    );
    assert_eq!(
        new_work["day"]["used_cost_micro_usd"],
        if first { 80 } else { 40 }
    );
    assert_eq!(new_work["day"]["allowed_tokens"], 1_000);
    assert_eq!(new_work["day"]["allowed_cost_micro_usd"], 5_000_000);
    assert_eq!(new_work["month"]["used_tokens"], 310);
    assert_eq!(new_work["month"]["used_cost_micro_usd"], 80);
    assert_eq!(new_work["month"]["allowed_tokens"], 9_000);
    assert_eq!(seconds(&new_work["day"]["ends_at"])?, day_end);
    assert_eq!(seconds(&new_work["month"]["ends_at"])?, month_end);

    let archive = limit(&body, "archive_work");
    assert_eq!(archive["purposes"], json!(["archive"]));
    assert_eq!(archive["waiting"], 1);
    assert_eq!(archive["day"]["used_tokens"], 8);
    assert_eq!(archive["day"]["allowed_cost_micro_usd"], 77);

    let embeddings = limit(&body, "embeddings");
    assert_eq!(embeddings["model"], "vendor/embed");
    assert_eq!(embeddings["waiting"], 0);
    assert_eq!(embeddings["month"]["used_tokens"], 0);
    assert_eq!(embeddings["month"]["allowed_tokens"], 555);
    database.cleanup().await?;
    Ok(())
}

fn seconds(instant: &Value) -> TestResult<i64> {
    let text = instant.as_str().ok_or("no instant")?;
    let instant: ratatoskr_identifiers::WireTimestamp = serde_json::from_value(json!(text))?;
    Ok(instant.as_jiff().as_second())
}

#[tokio::test]
async fn the_series_groups_the_ledger_by_day_purpose_and_model() -> TestResult {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let config = Config::from_environment(PAID)?;
    let call = |model, cost| Call("inference", "openrouter", model, 10, 2, cost);
    record(pool, "date_trunc('day', now())", call("a/one", 3)).await?;
    record(pool, "now()", call("a/one", 4)).await?;
    record(pool, "now()", call("b/two", 5)).await?;
    record(
        pool,
        "now()",
        Call("embeddings", "openai", "old/embed", 50, 0, 6),
    )
    .await?;
    record(pool, "now() - interval '2 days'", call("a/one", 7)).await?;
    record(
        pool,
        "date_trunc('day', now()) - interval '2 days 1 second'",
        call("a/one", 1_000),
    )
    .await?;
    let day = |ago: i32| {
        sqlx::query_scalar::<_, String>(
            "select to_char(now() - make_interval(days => $1), 'YYYY-MM-DD')",
        )
        .bind(ago)
        .fetch_one(pool)
    };
    let (today, before, oldest) = (day(0).await?, day(2).await?, day(3).await?);

    let body = report(&database, &config, "?days=3").await?;

    assert_eq!(body["from"], json!(before));
    assert_eq!(body["to"], json!(today));
    assert_eq!(body["recorded_since"], json!(oldest));
    let entry = |date: &str, purpose: &str, provider: &str, model: &str, n: [i64; 4]| {
        json!({
            "date": date, "purpose": purpose, "provider": provider, "model": model,
            "calls": n[0], "input_tokens": n[1], "output_tokens": n[2], "cost_micro_usd": n[3],
        })
    };
    assert_eq!(
        body["days"],
        json!([
            entry(&before, "inference", "openrouter", "a/one", [1, 10, 2, 7]),
            entry(&today, "embeddings", "openai", "old/embed", [1, 50, 0, 6]),
            entry(&today, "inference", "openrouter", "a/one", [2, 20, 4, 7]),
            entry(&today, "inference", "openrouter", "b/two", [1, 10, 2, 5]),
        ])
    );
    database.cleanup().await?;
    Ok(())
}

/// Work that costs nothing must not look like paid work that was free.
#[tokio::test]
async fn an_installation_without_a_paid_provider_has_no_limits() -> TestResult {
    let database = TestDatabase::create().await?;
    let fixture = Config::from_environment(PAID.into_iter().take(2).chain([
        ("RATATOSKR__INGEST__PROVIDER_MODE", "fixture"),
        // A key alone spends nothing while the worker answers from the fixture.
        PAID[2],
        PAID[3],
        PAID[4],
        PAID[5],
    ]))?;
    for config in [Config::default(), fixture] {
        let body = report(&database, &config, "").await?;
        assert_eq!(body["limits"], json!([]));
        assert_eq!(body["days"], json!([]));
        assert_eq!(body["recorded_since"], Value::Null);
    }
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_wrong_request_and_a_failed_read_are_told_apart() -> TestResult {
    let database = TestDatabase::create().await?;
    let config = Config::default();
    for query in ["?days=0", "?days=93", "?days=x", "?tenant=user:a"] {
        let (status, body) = get(&database, &config, query).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
        assert_eq!(body, json!({"error": "invalid_parameters"}));
    }
    report(&database, &config, "?days=92").await?;
    sqlx::query("alter table knowledge.provider_usage rename to gone")
        .execute(database.database.pool())
        .await?;
    let (status, body) = get(&database, &config, "").await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body, json!({"error": "model_usage_unavailable"}));
    database.cleanup().await?;
    Ok(())
}
