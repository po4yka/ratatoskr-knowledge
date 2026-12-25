//! The check itself, apart from `main`, so that an offline test can run it against a local fake.

use std::cmp::Ordering;
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};

use ratatoskr_knowledge::{
    AnswerFacts, Config, EmbeddingProvider as _, EmbeddingsProviderConfig, EmbeddingsSettings,
    HttpEmbeddings, OpenRouterProvider, OpenRouterSettings, ProviderFailure, ProviderResponse,
    RateLimiter, RetryPolicy, TokenPrices, load_cases,
};

use self::families::Case;

#[path = "families.rs"]
mod families;

pub(crate) type Outcome<T> = Result<T, Box<dyn std::error::Error>>;

/// Runs the check of the configured models, writes one line for each case and query, and returns
/// whether all of them passed.
///
/// Each case is one call without a repair, so the line shows the first answer of the model.
pub(crate) async fn run(config: &Config, output: &mut dyn Write) -> Outcome<bool> {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures");
    let mut articles = load_cases(&fixtures.join("eval/cases"))?;
    articles.extend(load_cases(&fixtures.join("live_check/cases"))?);
    let mut cases = Vec::new();
    for article in articles {
        cases.push(families::article(
            article,
            config.limits.context_characters,
        )?);
    }
    let sources = std::fs::read(fixtures.join("live_check/families.json"))?;
    cases.extend(families::others(&sources, config)?);
    let provider = article_provider(config)?;
    let limiter = per_minute(config.limits.provider_requests_per_minute)?;
    let mut passed_cases = 0_usize;
    for case in &cases {
        limiter.admit().await;
        passed_cases += usize::from(check_case(&provider, case, output).await?);
    }
    let retrieval: Retrieval =
        serde_json::from_slice(&std::fs::read(fixtures.join("live_check/retrieval.json"))?)?;
    let (passed_queries, queries) = if let Some(settings) = &config.provider.embeddings {
        let passed = check_embeddings(config, settings, &retrieval, output).await?;
        (passed, retrieval.queries.len())
    } else {
        writeln!(output, "embeddings not configured")?;
        (0, 0)
    };
    writeln!(
        output,
        "total cases={passed_cases}/{} queries={passed_queries}/{queries}",
        cases.len()
    )?;
    Ok(passed_cases == cases.len() && passed_queries == queries)
}

fn article_provider(config: &Config) -> Outcome<OpenRouterProvider> {
    let configured =
        config.provider.openrouter.as_ref().ok_or(
            "set the API key, the model and the prices of RATATOSKR__PROVIDER__OPENROUTER__",
        )?;
    let call_deadline = Duration::from_millis(config.limits.provider_timeout_ms);
    Ok(OpenRouterProvider::new(OpenRouterSettings {
        base_url: configured.base_url.clone(),
        model: configured.model.clone(),
        credential: configured.api_key.clone(),
        max_output_tokens: config.limits.provider_max_output_tokens,
        prices: TokenPrices {
            input_micro_usd_per_mtoken: configured.input_micro_usd_per_mtoken,
            output_micro_usd_per_mtoken: configured.output_micro_usd_per_mtoken,
        },
        reasoning_effort: configured.reasoning_effort,
        response_byte_cap: config.limits.raw_response_bytes,
        call_deadline,
        connect_timeout: call_deadline.min(Duration::from_secs(5)),
        retry: RetryPolicy::new(3, 200, 2_000),
    })?)
}

fn per_minute(requests: u32) -> Outcome<RateLimiter> {
    let spacing = Duration::try_from_secs_f64(60.0 / f64::from(requests))?;
    Ok(RateLimiter::new(spacing))
}

async fn check_case(
    provider: &OpenRouterProvider,
    case: &Case,
    output: &mut dyn Write,
) -> Outcome<bool> {
    let started = Instant::now();
    let (answer, facts) = provider.generate_with_facts(&case.request).await;
    let latency_ms = started.elapsed().as_millis();
    let usage = match &answer {
        Ok(response) => Some(response.usage),
        Err(failure) => failure.usage,
    };
    let verdict = Verdict::of(case, &answer);
    let result = if verdict.failed.is_empty() {
        "pass".to_owned()
    } else {
        format!("fail:{}", verdict.failed.join(","))
    };
    let AnswerFacts {
        finish_reason,
        provider,
        reasoning_tokens,
        cost_usd,
    } = facts;
    writeln!(
        output,
        "case={} result={result} content={} finish_reason={} provider={} script={} input_tokens={} \
         output_tokens={} reasoning_tokens={} latency_ms={latency_ms} cost_usd={}{}",
        case.id,
        verdict.content,
        if finish_reason.is_empty() {
            "none"
        } else {
            finish_reason
        },
        known(provider),
        verdict.script,
        known(usage.map(|usage| usage.input_tokens)),
        known(usage.map(|usage| usage.output_tokens)),
        known(reasoning_tokens),
        known(cost_usd.map(|cost| format!("{cost:.6}"))),
        verdict.detail,
    )?;
    Ok(verdict.failed.is_empty())
}

fn known<T: std::fmt::Display>(value: Option<T>) -> String {
    value.map_or_else(|| "unknown".to_owned(), |value| value.to_string())
}

/// What the line of a case says about the answer without a word of it.
struct Verdict {
    failed: Vec<String>,
    /// `bare` JSON, anything in a code fence (`fenced`), `other` text, or `none`.
    content: &'static str,
    /// The letters of the summary: the answer has to be in the language of the source.
    script: &'static str,
    /// The numbers of the checks that failed.
    detail: String,
}

impl Verdict {
    fn of(case: &Case, answer: &Result<ProviderResponse, ProviderFailure>) -> Self {
        let mut verdict = Self {
            failed: Vec::new(),
            content: "none",
            script: "none",
            detail: String::new(),
        };
        let response = match answer {
            Ok(response) => response,
            Err(failure) => {
                verdict.failed.push(failure.class.as_str().to_owned());
                return verdict;
            }
        };
        let text = response.bytes.trim_ascii();
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(text) else {
            verdict.content = match text {
                [] => "none",
                text if text.starts_with(b"```") => "fenced",
                _ => "other",
            };
            verdict.failed.push("json_syntax".to_owned());
            return verdict;
        };
        verdict.content = "bare";
        let judged = (case.judge)(&value);
        verdict.failed = judged.failed;
        verdict.detail = judged.detail;
        if let Some(summary) = &judged.summary {
            verdict.script = script(summary);
            if verdict.script != script(&case.source) {
                verdict.failed.push("language".to_owned());
            }
        }
        verdict
    }
}

fn script(text: &str) -> &'static str {
    let letters = text.chars().filter(|letter| letter.is_alphabetic());
    let (cyrillic, other): (Vec<char>, Vec<char>) =
        letters.partition(|letter| ('\u{400}'..='\u{4ff}').contains(letter));
    if cyrillic.len() > other.len() {
        "cyrillic"
    } else {
        "latin"
    }
}

/// Texts on different subjects, and queries that belong to one text each.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Retrieval {
    texts: Vec<Text>,
    queries: Vec<Query>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Text {
    id: String,
    text: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    id: String,
    text: String,
    expected: String,
}

async fn check_embeddings(
    config: &Config,
    configured: &EmbeddingsProviderConfig,
    retrieval: &Retrieval,
    output: &mut dyn Write,
) -> Outcome<usize> {
    let call_deadline = Duration::from_millis(config.limits.embeddings_timeout_ms);
    let provider = HttpEmbeddings::new(EmbeddingsSettings {
        backend: configured.backend,
        base_url: configured.base_url.clone(),
        model: configured.model.clone(),
        credential: configured.api_key.clone(),
        input_micro_usd_per_mtoken: configured.input_micro_usd_per_mtoken,
        dimensions: u16::try_from(configured.dimensions)?,
        prompt_version: configured.prompt_version.clone(),
        max_input_characters: config.limits.embeddings_max_input_characters,
        response_byte_cap: config.limits.raw_response_bytes,
        call_deadline,
        connect_timeout: call_deadline.min(Duration::from_secs(5)),
        retry: RetryPolicy::new(3, 200, 2_000),
    })?;
    let limiter = per_minute(config.limits.embeddings_requests_per_minute)?;
    let texts = retrieval.texts.iter().map(|text| text.text.clone());
    let queries = retrieval.queries.iter().map(|query| query.text.clone());
    let embedded = async {
        let texts = embed(&provider, &limiter, texts.collect()).await?;
        let queries = embed(&provider, &limiter, queries.collect()).await?;
        Ok::<_, ProviderFailure>((texts, queries))
    };
    let ((texts, text_tokens), (queries, query_tokens)) = match embedded.await {
        Ok(embedded) => embedded,
        Err(failure) => {
            let class = failure.class.as_str();
            writeln!(output, "embeddings result=fail:{class}")?;
            return Ok(0);
        }
    };
    writeln!(
        output,
        "embeddings dimensions={} texts={} input_tokens={}",
        texts.first().map_or(0, Vec::len),
        texts.len(),
        text_tokens + query_tokens
    )?;
    let mut passed = 0;
    for (query, vector) in retrieval.queries.iter().zip(&queries) {
        let own = retrieval
            .texts
            .iter()
            .position(|text| text.id == query.expected)
            .ok_or("a query names an unknown text")?;
        let similarities: Vec<f32> = texts.iter().map(|text| cosine(vector, text)).collect();
        let own_similarity = similarities.get(own).copied().unwrap_or(f32::NAN);
        // A text that is as near as the own one counts as before it.
        let others = similarities.iter().enumerate().filter(|(at, _)| *at != own);
        let best_other = others.clone().map(|(_, other)| *other).fold(-1.0, f32::max);
        let before = |other: f32| other.partial_cmp(&own_similarity) != Some(Ordering::Less);
        let rank = 1 + others.filter(|(_, other)| before(**other)).count();
        let result = if rank == 1 { "pass" } else { "fail" };
        writeln!(
            output,
            "query={} result={result} rank={rank} own_similarity={own_similarity:.3} \
             best_other={best_other:.3}",
            query.id
        )?;
        passed += usize::from(rank == 1);
    }
    Ok(passed)
}

async fn embed(
    provider: &HttpEmbeddings,
    limiter: &RateLimiter,
    inputs: Vec<String>,
) -> Result<(Vec<Vec<f32>>, u64), ProviderFailure> {
    let (mut vectors, mut tokens) = (Vec::new(), 0);
    for group in inputs.chunks(provider.inputs_per_request()) {
        limiter.admit().await;
        let response = provider.embed(group.to_vec()).await?;
        vectors.extend(response.vectors);
        tokens += response.input_tokens;
    }
    Ok((vectors, tokens))
}

fn cosine(left: &[f32], right: &[f32]) -> f32 {
    let dot = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(a, b)| a * b).sum::<f32>();
    dot(left, right) / (dot(left, left) * dot(right, right)).sqrt()
}
