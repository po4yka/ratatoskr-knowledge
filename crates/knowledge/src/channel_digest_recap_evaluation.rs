//! Deterministic offline quality gate for synthetic channel-recap fixtures.

use crate::{
    ChannelRecapContextError, ChannelRecapContextPolicy, ChannelRecapOutputLanguage,
    DigestManifestError, PreparedChannelRecapContext, prepare_channel_recap_context,
    validate_channel_recap_model_output, verify_digest_manifest,
};
use ratatoskr_channel_digest_contracts::KnowledgeChannelDigestRecapRequested;
use sha2::{Digest as _, Sha256};

const METRICS: [&str; 6] = [
    "schema",
    "citations",
    "unsupported_claims",
    "coverage",
    "context_digest",
    "budgets",
];

/// One stable channel-recap evaluation metric.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelRecapEvalCheck {
    /// Stable metric name.
    pub name: String,
    /// Whether the fixture met the metric.
    pub passed: bool,
}

/// All metric outcomes for one synthetic fixture.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelRecapEvalCaseReport {
    /// Stable fixture identifier.
    pub case_id: String,
    /// Deterministic metric outcomes.
    pub checks: Vec<ChannelRecapEvalCheck>,
}

/// Complete channel-recap offline evaluation artifact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelRecapEvaluationReport {
    /// Stable case order.
    pub cases: Vec<ChannelRecapEvalCaseReport>,
}

/// Safe committed-fixture evaluation failure.
#[derive(Debug, thiserror::Error)]
pub enum ChannelRecapEvaluationError {
    /// Committed fixture bytes could not be read, decoded, or evaluated.
    #[error("channel recap evaluation fixtures are invalid")]
    Fixture,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct EvalCorpus {
    cases: Vec<EvalFixture>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct EvalFixture {
    id: String,
    expectation: EvalExpectation,
    output_language: String,
    max_characters: usize,
    sources: Vec<EvalSource>,
    #[serde(default)]
    duplicate_first_source: bool,
    #[serde(default)]
    warnings: Vec<String>,
    #[serde(default)]
    unsupported_markers: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum EvalExpectation {
    Accepted,
    Empty,
    ManifestRejected,
    ContextBudget,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct EvalSource {
    channel: u16,
    message_id: u64,
    revision: u32,
    published_at: String,
    content: String,
    #[serde(default)]
    content_truncated: bool,
}

/// Runs the committed synthetic channel-recap corpus without a network or provider.
///
/// # Errors
///
/// Returns a safe fixture error when the committed corpus is malformed.
pub fn run_committed_channel_recap_evaluation()
-> Result<ChannelRecapEvaluationReport, ChannelRecapEvaluationError> {
    let corpus: EvalCorpus = serde_json::from_slice(include_bytes!(
        "../fixtures/channel_digest_recap_eval/cases.json"
    ))
    .map_err(|_| ChannelRecapEvaluationError::Fixture)?;
    if corpus.cases.is_empty() {
        return Err(ChannelRecapEvaluationError::Fixture);
    }
    let cases = corpus
        .cases
        .iter()
        .map(evaluate_case)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ChannelRecapEvaluationReport { cases })
}

fn evaluate_case(
    fixture: &EvalFixture,
) -> Result<ChannelRecapEvalCaseReport, ChannelRecapEvaluationError> {
    if fixture.expectation == EvalExpectation::Empty {
        return Ok(report(fixture, fixture.sources.is_empty()));
    }
    let (request, manifest_bytes) = fixture_manifest(fixture)?;
    let verified = verify_digest_manifest(&request, &manifest_bytes);
    if fixture.expectation == EvalExpectation::ManifestRejected {
        return Ok(report(
            fixture,
            matches!(verified, Err(DigestManifestError::Integrity)),
        ));
    }
    let verified = verified.map_err(|_| ChannelRecapEvaluationError::Fixture)?;
    let policy = ChannelRecapContextPolicy {
        max_sources: 100,
        max_channels: 20,
        max_characters: fixture.max_characters,
    };
    let context = prepare_channel_recap_context(&verified, policy);
    if fixture.expectation == EvalExpectation::ContextBudget {
        return Ok(report(
            fixture,
            matches!(context, Err(ChannelRecapContextError::ContextBudget)),
        ));
    }
    let context = context.map_err(|_| ChannelRecapEvaluationError::Fixture)?;
    let repeated = prepare_channel_recap_context(&verified, policy)
        .map_err(|_| ChannelRecapEvaluationError::Fixture)?;
    let language = output_language(&fixture.output_language)?;
    let result = fixture_result(fixture, &context);
    let validated =
        validate_channel_recap_model_output(&result, &context, &verified.digest_hex, language);
    let encoded =
        serde_json::to_string(&result).map_err(|_| ChannelRecapEvaluationError::Fixture)?;
    let included = context
        .sources
        .iter()
        .map(|source| source.revision_ref.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    let citations_pass = result
        .get("topics")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .flat_map(|topic| {
            topic
                .get("citations")
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
        })
        .filter_map(serde_json::Value::as_str)
        .all(|citation| included.contains(citation));
    let unsupported_pass = fixture
        .unsupported_markers
        .iter()
        .all(|marker| !encoded.contains(marker));
    let coverage_pass = context.selected_count == context.included_count + context.omitted_count
        && context.channel_count
            == context
                .sources
                .iter()
                .map(|source| source.channel_ref.as_str())
                .collect::<std::collections::BTreeSet<_>>()
                .len();
    let values = [
        validated.is_ok(),
        citations_pass,
        unsupported_pass,
        coverage_pass,
        context.context_digest_hex == repeated.context_digest_hex,
        context.used_characters <= fixture.max_characters
            && context.included_count <= 100
            && context.channel_count <= 20,
    ];
    Ok(ChannelRecapEvalCaseReport {
        case_id: fixture.id.clone(),
        checks: METRICS
            .into_iter()
            .zip(values)
            .map(|(name, passed)| ChannelRecapEvalCheck {
                name: name.to_owned(),
                passed,
            })
            .collect(),
    })
}

fn fixture_manifest(
    fixture: &EvalFixture,
) -> Result<(KnowledgeChannelDigestRecapRequested, Vec<u8>), ChannelRecapEvaluationError> {
    let mut sources = fixture
        .sources
        .iter()
        .enumerate()
        .map(|(index, source)| {
            let mut manifest_source = serde_json::json!({
                "revision_ref": format!(
                    "channel-post-revision:018f0000-0000-7000-8000-{index:012}"
                ),
                "channel_ref": format!(
                    "telegram-public-channel:018f0000-0000-7000-8000-{:012}",
                    100 + u64::from(source.channel)
                ),
                "channel_label": format!("Fixture {:02}", source.channel),
                "message_id": source.message_id.to_string(),
                "published_at": source.published_at,
                "content": source.content,
                "content_digest": {
                    "algorithm": "sha256",
                    "hex": sha256_hex(source.content.as_bytes())
                },
                "public_link": format!("https://t.me/fixture_{:02}/{}", source.channel, source.message_id),
                "revision": source.revision
            });
            if let (true, Some(object)) =
                (source.content_truncated, manifest_source.as_object_mut())
            {
                object.insert("content_truncated".to_owned(), true.into());
            }
            manifest_source
        })
        .collect::<Vec<_>>();
    sources.sort_by_key(contract_order);
    if fixture.duplicate_first_source {
        let duplicate = sources
            .first()
            .cloned()
            .ok_or(ChannelRecapEvaluationError::Fixture)?;
        sources.push(duplicate);
    }
    let channel_count = sources
        .iter()
        .filter_map(|source| source.get("channel_ref"))
        .filter_map(serde_json::Value::as_str)
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    let source_count = sources.len();
    let manifest = serde_json::json!({
        "schema": "channel_digest_manifest.v1",
        "manifest_ref": "channel-digest-manifest:018f0000-0000-7000-8000-000000000204",
        "owner": "user:018f0000-0000-7000-8000-000000000202",
        "digest_run_id": "018f0000-0000-7000-8000-000000000203",
        "window": {
            "start_at": "2026-08-20T10:00:00Z",
            "end_at": "2026-08-21T10:00:00Z"
        },
        "sources": sources
    });
    let bytes = serde_json::to_vec(&manifest).map_err(|_| ChannelRecapEvaluationError::Fixture)?;
    let request = serde_json::from_value(serde_json::json!({
        "operation_id": "018f0000-0000-7000-8000-000000000501",
        "owner": "user:018f0000-0000-7000-8000-000000000202",
        "digest_run_id": "018f0000-0000-7000-8000-000000000203",
        "window": {
            "start_at": "2026-08-20T10:00:00Z",
            "end_at": "2026-08-21T10:00:00Z"
        },
        "output_language": fixture.output_language,
        "source_count": source_count,
        "channel_count": channel_count,
        "manifest_ref": "channel-digest-manifest:018f0000-0000-7000-8000-000000000204",
        "manifest_digest": {"algorithm": "sha256", "hex": sha256_hex(&bytes)},
        "analysis_family": "channel_digest_recap",
        "analysis_contract": "channel_digest_recap.v1"
    }))
    .map_err(|_| ChannelRecapEvaluationError::Fixture)?;
    Ok((request, bytes))
}

/// The order the manifest contract requires: publication instant, channel, message, revision.
fn contract_order(source: &serde_json::Value) -> (String, String, u64, u64) {
    let text = |name: &str| {
        source
            .get(name)
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    (
        text("published_at"),
        text("channel_ref"),
        text("message_id").parse().unwrap_or_default(),
        source
            .get("revision")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or_default(),
    )
}

/// What a model returns for the fixture: the authored text and warnings only.
fn fixture_result(
    fixture: &EvalFixture,
    context: &PreparedChannelRecapContext,
) -> serde_json::Value {
    let citation = context
        .sources
        .first()
        .map_or_default(|source| source.revision_ref.as_str());
    let (overview, summary) = if fixture.output_language == "ru" {
        (
            "В проверенных сообщениях есть одно ограниченное обновление.",
            "Это изложение опирается на указанное сообщение.",
        )
    } else {
        (
            "The committed evidence contains a bounded synthetic update.",
            "This summary is grounded in the cited committed fixture.",
        )
    };
    serde_json::json!({
        "headline": "Synthetic grounded recap",
        "overview": overview,
        "topics": [{
            "label": "Synthetic update",
            "summary": summary,
            "citations": [citation]
        }],
        "notable_items": [],
        "warnings": fixture.warnings
    })
}

fn output_language(value: &str) -> Result<ChannelRecapOutputLanguage, ChannelRecapEvaluationError> {
    match value {
        "ru" => Ok(ChannelRecapOutputLanguage::Ru),
        "en" => Ok(ChannelRecapOutputLanguage::En),
        _ => Err(ChannelRecapEvaluationError::Fixture),
    }
}

fn report(fixture: &EvalFixture, passed: bool) -> ChannelRecapEvalCaseReport {
    ChannelRecapEvalCaseReport {
        case_id: fixture.id.clone(),
        checks: METRICS
            .into_iter()
            .map(|name| ChannelRecapEvalCheck {
                name: name.to_owned(),
                passed,
            })
            .collect(),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
