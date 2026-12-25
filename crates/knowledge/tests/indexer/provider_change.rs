//! A change of the embeddings provider: no comparison between two models, text search meanwhile,
//! and the explicit reindex as the only way to new vectors.

use std::time::Duration;

use ratatoskr_knowledge::test_support::{FakeReply, FakeTransport, TestDatabase};
use ratatoskr_knowledge::{
    ChunkPolicy, EmbeddingProvider as _, EmbeddingsBackend, EmbeddingsSettings, HttpEmbeddings,
    HybridRetriever, IndexingIdentity, ProviderSecret, RankingPath, ReindexScope, RetryPolicy,
    SearchQuery, count_sources_of_other_identities, execute_reindex,
};

use super::{
    IDENTITY_PROMPT_VERSION, SeededSource, fixture_vector, insert_legacy_chunk, seed_source,
};

#[tokio::test]
async fn a_new_provider_needs_a_reindex_and_text_search_works_before_it()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let source = seed_source(&database, "completed", true).await?;
    insert_legacy_chunk(&database, &source).await?;
    // The new provider answers with the exact vector that the old one stored.
    let transport = FakeTransport::start(vec![gemini_answer(); 5]).await?;
    let retriever = HybridRetriever::new(gemini(&transport)?);
    let identity = gemini(&transport)?.identity();
    let identity = IndexingIdentity {
        provider: identity.provider,
        model: identity.model,
        prompt_version: identity.prompt_version,
    };

    assert_eq!(count_sources_of_other_identities(pool, &identity).await?, 1);
    let by_text = titles(&retriever, &database, &source, "fixture").await?;
    assert_eq!(by_text, ["Indexing fixture"], "text search needs no vector");
    let by_vector = titles(&retriever, &database, &source, "unmatched").await?;
    assert!(
        by_vector.is_empty(),
        "a vector of the old model is never compared"
    );

    let summary = execute_reindex(
        &database.database,
        &gemini(&transport)?,
        ChunkPolicy::new(1600, 200)?,
        120_000,
        &ReindexScope::unrestricted(),
        |_, _| {},
    )
    .await?;

    assert_eq!((summary.sources_processed, summary.failures), (1, 0));
    assert_eq!(count_sources_of_other_identities(pool, &identity).await?, 0);
    let by_vector = titles(&retriever, &database, &source, "unmatched").await?;
    assert_eq!(by_vector, ["Indexing fixture"]);
    database.cleanup().await?;
    Ok(())
}

async fn titles(
    retriever: &HybridRetriever<HttpEmbeddings>,
    database: &TestDatabase,
    source: &SeededSource,
    text: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let query = SearchQuery::new(&source.tenant_ref, text, 10, 0)?;
    let (page, path) = retriever.page(database.database.pool(), &query).await?;
    assert_eq!(path, RankingPath::Hybrid);
    Ok(page.results.into_iter().map(|hit| hit.title).collect())
}

fn gemini_answer() -> FakeReply {
    let body = serde_json::json!({
        "embedding": { "values": fixture_vector(&[(3, 1.0)]).to_vec() },
        "usageMetadata": { "promptTokenCount": 3 },
    });
    FakeReply::bytes(200, body.to_string().into_bytes())
}

fn gemini(transport: &FakeTransport) -> Result<HttpEmbeddings, Box<dyn std::error::Error>> {
    Ok(HttpEmbeddings::new(EmbeddingsSettings {
        backend: EmbeddingsBackend::Gemini,
        base_url: format!("http://{}", transport.local_addr()),
        model: "gemini-embedding-2".to_owned(),
        credential: ProviderSecret::new("test-key".to_owned()),
        input_micro_usd_per_mtoken: 0,
        dimensions: 1536,
        prompt_version: IDENTITY_PROMPT_VERSION.to_owned(),
        max_input_characters: 8_000,
        response_byte_cap: 65_536,
        call_deadline: Duration::from_secs(5),
        connect_timeout: Duration::from_secs(1),
        retry: RetryPolicy::new(1, 0, 0),
    })?)
}
