//! A run that cannot be indexed never holds back the runs behind it.

use std::sync::Arc;
use std::time::Duration;

use ratatoskr_knowledge::test_support::{FakeReply, FakeTransport, TestDatabase};
use ratatoskr_knowledge::{
    BudgetLedger, BudgetLimits, ChunkPolicy, ControlledEmbeddings, EmbeddingsBackend,
    EmbeddingsSettings, HttpEmbeddings, Indexer, IndexerLimits, IndexingIdentity, ProviderError,
    ProviderSecret, RateLimiter, RetryPolicy, ScriptedEmbeddingProvider, ScriptedEmbeddingSuccess,
    TokenPrices, count_pending_indexing,
};

use super::{SeededSource, scripted_provider, seed_source};

const HEALTHY: Result<ScriptedEmbeddingSuccess, ProviderError> =
    Ok(ScriptedEmbeddingSuccess { input_tokens: 9 });

/// An indexer that takes one source for each pass, so the first source in the queue is the only one.
fn one_by_one(
    database: &TestDatabase,
    provider: ScriptedEmbeddingProvider,
    max_failure_attempts: i32,
) -> Result<Indexer<ScriptedEmbeddingProvider>, Box<dyn std::error::Error>> {
    Ok(Indexer::new(
        &database.database,
        provider,
        ChunkPolicy::new(1600, 200)?,
        IndexerLimits {
            batch_sources: 1,
            max_input_characters: 120_000,
            max_failure_attempts,
        },
    ))
}

fn identity() -> IndexingIdentity {
    IndexingIdentity {
        provider: super::IDENTITY_PROVIDER.to_owned(),
        model: super::IDENTITY_MODEL.to_owned(),
        prompt_version: super::IDENTITY_PROMPT_VERSION.to_owned(),
    }
}

async fn state(
    database: &TestDatabase,
    source: &SeededSource,
) -> Result<String, Box<dyn std::error::Error>> {
    Ok(
        sqlx::query_scalar("select state from knowledge.analysis_runs where run_id = $1")
            .bind(source.run_id)
            .fetch_one(database.database.pool())
            .await?,
    )
}

#[tokio::test]
async fn a_run_without_a_search_entry_does_not_hold_the_queue()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let without_entry = seed_source(&database, "persisted", false).await?;
    let newer = seed_source(&database, "persisted", true).await?;

    one_by_one(&database, scripted_provider(vec![HEALTHY]), 5)?
        .process_pending()
        .await?;

    assert_eq!(state(&database, &newer).await?, "indexed");
    assert_eq!(state(&database, &without_entry).await?, "persisted");
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_failing_source_does_not_hold_the_queue() -> Result<(), Box<dyn std::error::Error>> {
    for max_failure_attempts in [1, 5] {
        let database = TestDatabase::create().await?;
        let failing = seed_source(&database, "persisted", true).await?;
        let newer = seed_source(&database, "persisted", true).await?;
        let indexer = one_by_one(
            &database,
            scripted_provider(vec![Err(ProviderError::Permanent), HEALTHY]),
            max_failure_attempts,
        )?;

        assert_eq!(indexer.process_pending().await?.failed, 1);
        assert_eq!(indexer.process_pending().await?.indexed, 1);

        assert_eq!(state(&database, &newer).await?, "indexed");
        assert_eq!(state(&database, &failing).await?, "persisted");
        let identity = identity();
        let waiting =
            count_pending_indexing(database.database.pool(), &identity, max_failure_attempts);
        assert_eq!(waiting.await?, i64::from(max_failure_attempts > 1));
        database.cleanup().await?;
    }
    Ok(())
}

/// A spent budget would otherwise use up the attempts of every waiting source within seconds, and
/// none of them would be tried again when the budget is back.
#[tokio::test]
async fn a_refusal_that_concerns_every_source_ends_the_pass_and_spends_no_attempt()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let source = seed_source(&database, "persisted", true).await?;
    seed_source(&database, "persisted", true).await?;
    let limits = IndexerLimits {
        batch_sources: 8,
        max_input_characters: 120_000,
        max_failure_attempts: 1,
    };
    let refused = || Err(ProviderError::BudgetExhausted);
    let indexer = Indexer::new(
        &database.database,
        scripted_provider(vec![refused(), HEALTHY, HEALTHY]),
        ChunkPolicy::new(1600, 200)?,
        limits,
    );

    let first = indexer.process_pending().await?;
    assert_eq!((first.failed, first.indexed), (1, 0), "the pass ends");
    let second = indexer.process_pending().await?;

    assert_eq!((second.failed, second.indexed), (0, 2));
    assert_eq!(state(&database, &source).await?, "indexed");
    database.cleanup().await?;
    Ok(())
}

/// `OpenRouter` answers 404 when no provider is within the configured price. The text is not at fault:
/// it keeps its attempts and gets its vector when the operator has corrected the price.
#[tokio::test]
async fn a_price_that_no_provider_accepts_spends_no_attempt()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let source = seed_source(&database, "persisted", true).await?;
    let refusal = r#"{"error":{"code":404,"message":"No allowed providers are available"}}"#;
    let answer = serde_json::json!({
        "data": [{"index": 0, "embedding": vec![1.0_f32; 1536]}],
        "usage": {"prompt_tokens": 3},
    });
    let transport = FakeTransport::start(vec![
        FakeReply::bytes(404, refusal.as_bytes().to_vec()),
        FakeReply::bytes(200, answer.to_string().into_bytes()),
    ])
    .await?;
    let provider = HttpEmbeddings::new(EmbeddingsSettings {
        backend: EmbeddingsBackend::OpenRouter,
        base_url: format!("http://{}", transport.local_addr()),
        model: "openai/text-embedding-3-small".to_owned(),
        credential: ProviderSecret::new("test-key".to_owned()),
        input_micro_usd_per_mtoken: 20_000,
        dimensions: 1536,
        prompt_version: "none.v1".to_owned(),
        max_input_characters: 8_000,
        response_byte_cap: 65_536,
        call_deadline: Duration::from_secs(5),
        connect_timeout: Duration::from_secs(1),
        retry: RetryPolicy::new(1, 0, 0),
    })?;
    let limits = IndexerLimits {
        batch_sources: 8,
        max_input_characters: 120_000,
        max_failure_attempts: 1,
    };
    let policy = ChunkPolicy::new(1600, 200)?;
    let indexer = Indexer::new(&database.database, provider, policy, limits);

    assert_eq!(indexer.process_pending().await?.failed, 1);
    let failures: i64 = sqlx::query_scalar("select count(*) from knowledge.embedding_failures")
        .fetch_one(database.database.pool())
        .await?;
    assert_eq!(failures, 0);
    assert_eq!(indexer.process_pending().await?.indexed, 1);

    assert_eq!(state(&database, &source).await?, "indexed");
    database.cleanup().await?;
    Ok(())
}

/// The pass ends at the first refusal, so only the owner of that source is told, and only once.
#[tokio::test]
async fn a_spent_budget_tells_the_owner_of_the_refused_source()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let refused = seed_source(&database, "persisted", true).await?;
    seed_source(&database, "persisted", true).await?;
    let provider = ControlledEmbeddings::new(
        scripted_provider(vec![]),
        Arc::new(RateLimiter::new(Duration::ZERO)),
        BudgetLedger::new(database.database.pool().clone()),
        BudgetLimits {
            daily_tokens: 0,
            monthly_tokens: 1_000_000,
            daily_cost_micro_usd: 1_000_000,
            monthly_cost_micro_usd: 1_000_000,
        },
        TokenPrices {
            input_micro_usd_per_mtoken: 0,
            output_micro_usd_per_mtoken: 0,
        },
    );
    let limits = IndexerLimits {
        batch_sources: 8,
        max_input_characters: 120_000,
        max_failure_attempts: 1,
    };
    let policy = ChunkPolicy::new(1600, 200)?;
    let indexer = Indexer::new(&database.database, provider, policy, limits);
    indexer.process_pending().await?;
    indexer.process_pending().await?;

    let raised: Vec<(String, String)> = sqlx::query_as(
        "select payload ->> 'tenant_id', payload -> 'payload' ->> 'message'
         from knowledge.outbox where subject = 'evt.platform.notification.raised.v1'",
    )
    .fetch_all(database.database.pool())
    .await?;
    let owner: String = sqlx::query_scalar(
        "select s.tenant_ref from knowledge.analysis_runs r
         join knowledge.source_refs s on s.source_ref_id = r.source_ref_id where r.run_id = $1",
    )
    .bind(refused.run_id)
    .fetch_one(database.database.pool())
    .await?;
    let message = "The daily token limit for search indexing is reached. \
                   New items are found only by their words until the next day (UTC).";
    assert_eq!(raised, vec![(owner, message.to_owned())]);
    database.cleanup().await?;
    Ok(())
}
