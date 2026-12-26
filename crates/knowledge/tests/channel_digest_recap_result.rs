//! Model-authored versus system-composed fields of the stored channel recap (XR-021
//! CONTRACTS.md S08).

use ratatoskr_channel_digest_contracts::ChannelDigestRecapDocument;
use ratatoskr_knowledge::test_support::recap::{
    fixture_source, model_output, provider_response, seed_recap_run,
};
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    BlobStore, ChannelRecapContextPolicy, ChannelRecapOutputLanguage, ChannelRecapPipeline,
    ChannelRecapWarning, PreparedChannelRecapContext, ScriptedProvider,
    build_channel_recap_provider_request, prepare_channel_recap_context,
    validate_channel_recap_model_output,
};

fn policy(max_characters: usize) -> ChannelRecapContextPolicy {
    ChannelRecapContextPolicy {
        max_sources: 100,
        max_channels: 20,
        max_characters,
    }
}

/// The scripted output of a recap in Russian.
fn russian_output(context: &PreparedChannelRecapContext) -> serde_json::Value {
    let mut output = model_output(context, &[]);
    for (place, text) in [
        (
            "/overview",
            "Источник рассказывает об одном событии в гавани.",
        ),
        (
            "/topics/0/summary",
            "Краткое изложение по одному полному сообщению.",
        ),
    ] {
        if let Some(value) = output.pointer_mut(place) {
            *value = text.into();
        }
    }
    output
}

/// A real model returns only the text it authored. The stored recap still carries the run's
/// manifest digest, the requested language and the exact coverage, and passes the existing
/// validator.
#[tokio::test]
async fn model_output_without_digest_language_or_coverage_composes_and_validates()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let seeded = seed_recap_run(
        &database.database,
        vec![fixture_source(600, 1, "bounded composition fixture")],
        "ru",
    )
    .await?;
    let context = prepare_channel_recap_context(&seeded.verified, policy(100_000))?;
    let provider = ScriptedProvider::new([Ok(provider_response(
        &russian_output(&context),
        "scripted-compose",
    )?)]);
    let root = TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(root.path(), 65_536);
    let pipeline = ChannelRecapPipeline::new(
        &database.database,
        &provider,
        &blobs,
        std::time::Duration::from_secs(1),
    );

    let recap = pipeline
        .execute(
            seeded.run_id,
            build_channel_recap_provider_request(&context, ChannelRecapOutputLanguage::Ru, 2_048)?,
            &context,
            &seeded.verified.digest_hex,
            ChannelRecapOutputLanguage::Ru,
        )
        .await?;

    assert_eq!(provider.call_count()?, 1);
    assert_eq!(
        recap.manifest_digest.hex.as_str(),
        seeded.verified.digest_hex
    );
    assert_eq!(recap.output_language, ChannelRecapOutputLanguage::Ru);
    assert_eq!(recap.coverage.selected_count, 1);
    assert_eq!(recap.coverage.included_count, 1);
    assert_eq!(recap.coverage.omitted_count, 0);
    assert_eq!(recap.coverage.channel_count, 1);
    assert_eq!(
        recap.warnings,
        [] as [ratatoskr_knowledge::ChannelRecapWarning; 0]
    );
    let stored: serde_json::Value = sqlx::query_scalar(
        "select result from knowledge.channel_recap_results where recap_run_id = $1",
    )
    .bind(seeded.run_id)
    .fetch_one(database.database.pool())
    .await?;
    assert_eq!(stored, serde_json::to_value(&recap)?);
    assert_eq!(stored["manifest_digest"]["hex"], seeded.verified.digest_hex);
    assert_eq!(stored["output_language"], "ru");
    database.cleanup().await?;
    Ok(())
}

/// Omitted sources are a system fact: the warning is added when the model did not say so and is
/// not duplicated when it did.
#[tokio::test]
async fn omitted_sources_add_the_context_omitted_warning_deterministically()
-> Result<(), Box<dyn std::error::Error>> {
    for model_warnings in [Vec::new(), vec!["context_omitted_sources"]] {
        let database = TestDatabase::create().await?;
        let seeded = seed_recap_run(
            &database.database,
            vec![
                fixture_source(610, 1, "highest priority complete source"),
                fixture_source(611, 1, "lower priority complete source"),
            ],
            "en",
        )
        .await?;
        let full = prepare_channel_recap_context(&seeded.verified, policy(100_000))?;
        let one_source = serde_json::to_string(full.sources.first().ok_or("no prepared source")?)?
            .chars()
            .count();
        let context = prepare_channel_recap_context(&seeded.verified, policy(one_source))?;
        assert_eq!(context.omitted_count, 1);
        let provider = ScriptedProvider::new([Ok(provider_response(
            &model_output(&context, &model_warnings),
            "scripted-omitted",
        )?)]);
        let root = TemporaryBlobRoot::create().await?;
        let blobs = BlobStore::new(root.path(), 65_536);
        let recap = ChannelRecapPipeline::new(
            &database.database,
            &provider,
            &blobs,
            std::time::Duration::from_secs(1),
        )
        .execute(
            seeded.run_id,
            build_channel_recap_provider_request(&context, ChannelRecapOutputLanguage::En, 2_048)?,
            &context,
            &seeded.verified.digest_hex,
            ChannelRecapOutputLanguage::En,
        )
        .await?;

        assert_eq!(
            recap.warnings,
            vec![ChannelRecapWarning::ContextOmittedSources]
        );
        assert_eq!(recap.coverage.selected_count, 2);
        assert_eq!(recap.coverage.included_count, 1);
        assert_eq!(recap.coverage.omitted_count, 1);
        database.cleanup().await?;
    }
    Ok(())
}

/// The provider sees the requested language and a schema that asks only for model-authored
/// fields.
#[tokio::test]
async fn provider_request_carries_the_requested_language_and_a_model_output_schema_without_digest_fields()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let seeded = seed_recap_run(
        &database.database,
        vec![
            fixture_source(620, 1, "first language fixture"),
            fixture_source(621, 2, "second language fixture"),
        ],
        "ru",
    )
    .await?;
    let context = prepare_channel_recap_context(&seeded.verified, policy(100_000))?;
    let request =
        build_channel_recap_provider_request(&context, ChannelRecapOutputLanguage::Ru, 2_048)?;
    assert_eq!(request.output_language, ChannelRecapOutputLanguage::Ru);

    let provider = ScriptedProvider::new([Ok(provider_response(
        &russian_output(&context),
        "scripted-language",
    )?)]);
    let root = TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(root.path(), 65_536);
    // The outcome is not the subject here; the request the provider received is.
    let _outcome = ChannelRecapPipeline::new(
        &database.database,
        &provider,
        &blobs,
        std::time::Duration::from_secs(1),
    )
    .execute(
        seeded.run_id,
        request,
        &context,
        &seeded.verified.digest_hex,
        ChannelRecapOutputLanguage::Ru,
    )
    .await;

    let requests = provider.requests()?;
    let sent = requests.first().ok_or("the provider was not called")?;
    let properties = sent.output_schema["properties"]
        .as_object()
        .ok_or("the output schema has no properties")?;
    for authored in [
        "headline",
        "overview",
        "topics",
        "notable_items",
        "warnings",
    ] {
        assert!(properties.contains_key(authored), "missing {authored}");
    }
    for system_owned in [
        "manifest_digest",
        "coverage",
        "output_language",
        "contract_version",
        "prompt_version",
        "context_version",
    ] {
        assert!(
            !properties.contains_key(system_owned),
            "the model must not be asked for {system_owned}"
        );
    }
    let source_json: serde_json::Value = serde_json::from_str(&sent.source_content)?;
    assert_eq!(source_json["output_language"], "ru");
    assert_eq!(source_json["included_source_count"], 2);
    database.cleanup().await?;
    Ok(())
}

/// The digest service relays the stored recap as the contract type. Every recap that Knowledge
/// accepts decodes into it and comes back equal, also with every text and list at its longest.
#[tokio::test]
async fn an_accepted_recap_is_the_contract_document_without_a_loss()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    // One source more than the context takes, so that the coverage has an omission.
    let sources = (1..=11)
        .map(|index| fixture_source(700 + index, 1, "bounded source"))
        .collect();
    let seeded = seed_recap_run(&database.database, sources, "ru").await?;
    let context = prepare_channel_recap_context(
        &seeded.verified,
        ChannelRecapContextPolicy {
            max_sources: 10,
            ..policy(100_000)
        },
    )?;
    let citations: Vec<_> = context.sources.iter().map(|s| &s.revision_ref).collect();
    assert_eq!((citations.len(), context.omitted_count), (10, 1));
    // The bounds count characters, and each of these has two bytes.
    let text = |length: usize| "ж".repeat(length);
    let sentence = |length: usize| format!("{}.", text(length - 1));
    let topic = serde_json::json!({
        "label": text(80), "summary": sentence(400), "citations": citations
    });
    let item = serde_json::json!({
        "title": text(160), "summary": sentence(320), "citations": citations
    });
    let longest = serde_json::json!({
        "headline": text(160),
        "overview": sentence(1_600),
        "topics": vec![topic; 5],
        "notable_items": vec![item; 5],
        "warnings": [
            "partial_acquisition", "context_omitted_sources", "conflicting_sources",
            "edited_sources", "limited_evidence"
        ]
    });

    for answer in [russian_output(&context), longest] {
        let stored = serde_json::to_value(validate_channel_recap_model_output(
            &answer,
            &context,
            &seeded.verified.digest_hex,
            ChannelRecapOutputLanguage::Ru,
        )?)?;
        let document: ChannelDigestRecapDocument = serde_json::from_value(stored.clone())?;
        // Only the versions and the manifest digest have no member of their own.
        assert_eq!(document.extensions.len(), 4);
        assert_eq!(serde_json::to_value(&document)?, stored);
    }
    database.cleanup().await?;
    Ok(())
}

/// `PostgreSQL` cannot store U+0000, so an answer that has it is repaired and never persisted.
#[tokio::test]
async fn an_answer_with_nul_is_repaired_before_it_is_stored()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let sources = vec![fixture_source(601, 1, "bounded composition fixture")];
    let seeded = seed_recap_run(&database.database, sources, "ru").await?;
    let context = prepare_channel_recap_context(&seeded.verified, policy(100_000))?;
    let clean = russian_output(&context);
    let mut dirty = clean.clone();
    dirty["headline"] = "Grounded\u{0}recap".into();
    let provider = ScriptedProvider::new([
        Ok(provider_response(&dirty, "scripted-nul")?),
        Ok(provider_response(&clean, "scripted-repair")?),
    ]);
    let root = TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(root.path(), 65_536);

    let recap = ChannelRecapPipeline::new(
        &database.database,
        &provider,
        &blobs,
        std::time::Duration::from_secs(1),
    )
    .execute(
        seeded.run_id,
        build_channel_recap_provider_request(&context, ChannelRecapOutputLanguage::Ru, 2_048)?,
        &context,
        &seeded.verified.digest_hex,
        ChannelRecapOutputLanguage::Ru,
    )
    .await?;

    assert_eq!(recap.headline, "Grounded fixture recap");
    assert_eq!(provider.call_count()?, 2);
    database.cleanup().await?;
    Ok(())
}
