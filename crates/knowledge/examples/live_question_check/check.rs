//! The check itself, apart from `main`, so that an offline test can run it against a local fake.

use std::cmp::Ordering;
use std::io::Write;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::{
    BudgetLedger, BudgetLimits, ChunkPolicy, Config, ControlledEmbeddings, ControlledProvider,
    Database, EmbeddingIdentity, EmbeddingProvider, EmbeddingsSettings, HttpEmbeddings,
    NewQuestion, OpenRouterProvider, OpenRouterSettings, PassageFinder, PassageQuery,
    QuestionState, QuestionView, QuestionWorker, Questions, RateLimiter, RetryPolicy,
    SpendControls, TokenPrices, chunk_article,
};
use tokio::sync::Notify;
use uuid::Uuid;

use self::support::{
    Kind, Outcome, Question, attacks, entry, index, library, noise, questions, store,
};

#[path = "../../tests/questions_support/mod.rs"]
pub(crate) mod support;

/// The most that the answers can cost, in micro US dollars.
const ANSWERS_MICRO_USD: u64 = 140_000;

/// The most that the vectors can cost, in micro US dollars.
const VECTORS_MICRO_USD: u64 = 40_000;

/// Questions that are asked together. A tenant can have five open ones.
const TOGETHER: usize = 5;

type Embeddings = ControlledEmbeddings<HttpEmbeddings>;
type Worker = QuestionWorker<ControlledProvider<OpenRouterProvider>, Embeddings>;

/// What the check asks and where.
struct Check {
    database: TestDatabase,
    tenant: String,
    finder: PassageFinder<Embeddings>,
    worker: Worker,
    questions: Questions,
}

/// One stored chunk with its vector.
struct Chunk {
    text: String,
    vector: Vec<f32>,
}

/// The places of the passage that answers a question.
struct Found {
    place: Option<usize>,
    passages: usize,
    own_similarity: Option<f32>,
    best_other: Option<f32>,
}

/// Reads the arguments `<kind> <times>`: the kind of the questions to ask, and how often each.
pub(crate) fn repeated(arguments: &[String]) -> Outcome<Option<(Kind, NonZeroUsize)>> {
    match arguments {
        [] => Ok(None),
        [kind, times] => {
            let kind = serde_json::from_value(serde_json::Value::from(kind.as_str()))?;
            Ok(Some((kind, times.parse()?)))
        }
        _ => Err("give no argument, or a kind such as cross_language and a number".into()),
    }
}

/// Runs the check, writes the result and the answer of each question, and returns whether all of them passed.
pub(crate) async fn run(
    config: &Config,
    repeated: Option<(Kind, NonZeroUsize)>,
    output: &mut dyn Write,
) -> Outcome<bool> {
    let database = TestDatabase::create().await?;
    let tenant = support::tenant();
    let policy = ChunkPolicy::new(
        config.limits.chunk_target_characters,
        config.limits.chunk_overlap_characters,
    )?;
    let handle = database.database.clone();
    let mut asked = questions()?;
    for (question, sources) in attacks()? {
        for source in &sources {
            store(&database, &tenant, source).await?;
        }
        asked.push(question);
    }
    if let Some((kind, times)) = repeated {
        asked.retain(|question| question.kind == kind);
        asked = vec![asked; times.get()].concat();
    }
    let chunks = fill(config, &database, &tenant, policy).await?;
    let embeddings = || embeddings(config, &handle);
    let finder = |embeddings| PassageFinder::new(handle.clone(), embeddings, policy);
    let check = Check {
        worker: QuestionWorker::new(
            handle.clone(),
            model(config, &handle)?,
            finder(embeddings()?),
            Duration::from_millis(config.limits.provider_timeout_ms),
            Arc::new(Notify::new()),
        ),
        finder: finder(embeddings()?),
        questions: Questions::new(&handle),
        tenant,
        database,
    };
    let vectors = match embeddings()? {
        Some(embeddings) => {
            let texts = asked.iter().map(|question| question.text.clone()).collect();
            embeddings.embed(texts).await?.vectors
        }
        None => Vec::new(),
    };
    let (mut passed, mut position) = (0, 0);
    for group in asked.chunks(TOGETHER) {
        let views = check.answer(group).await?;
        for (question, view) in group.iter().zip(views) {
            let vector = vectors.get(position).map(Vec::as_slice);
            position += 1;
            let found = check.find(question, vector, &chunks).await?;
            passed += usize::from(report(question, &view, &found, output)?);
        }
    }
    let spent: (i64, i64, i64, i64, i64, i64) = sqlx::query_as(
        "select count(*) filter (where purpose = 'question'),
                coalesce(sum(estimated_cost_micro_usd)
                         filter (where purpose = 'question'), 0)::bigint,
                coalesce(sum(estimated_cost_micro_usd)
                         filter (where purpose = 'embeddings'), 0)::bigint,
                coalesce(sum(input_tokens) filter (where purpose = 'question'), 0)::bigint,
                coalesce(sum(output_tokens) filter (where purpose = 'question'), 0)::bigint,
                (select count(*) from knowledge.question_attempts
                 where ordinal = 1 and outcome = 'invalid')
         from knowledge.provider_usage",
    )
    .fetch_one(check.database.database.pool())
    .await?;
    writeln!(
        output,
        "total questions={passed}/{} calls={} repairs={} input_tokens={} output_tokens={} answers_micro_usd={} vectors_micro_usd={} \
         bound_micro_usd={}",
        asked.len(),
        spent.0,
        spent.5,
        spent.3,
        spent.4,
        spent.1,
        spent.2,
        ANSWERS_MICRO_USD + VECTORS_MICRO_USD
    )?;
    check.database.cleanup().await?;
    Ok(passed == asked.len())
}

impl Check {
    async fn answer(&self, group: &[Question]) -> Outcome<Vec<QuestionView>> {
        let mut ids = Vec::new();
        for question in group {
            let question_id = Uuid::now_v7();
            let new = NewQuestion {
                question_id,
                tenant_ref: self.tenant.clone(),
                question: question.text.clone(),
                families: Vec::new(),
            };
            self.questions.ask(&new).await?;
            ids.push(question_id);
        }
        // Each of them takes one question; the ones beyond the group find an empty queue.
        let worker = &self.worker;
        tokio::try_join!(
            worker.answer_next(),
            worker.answer_next(),
            worker.answer_next(),
            worker.answer_next(),
            worker.answer_next()
        )?;
        let mut views = Vec::new();
        for id in ids {
            views.push(self.questions.read(&self.tenant, id).await?);
        }
        Ok(views)
    }

    async fn find(
        &self,
        question: &Question,
        vector: Option<&[f32]>,
        chunks: &[Chunk],
    ) -> Outcome<Found> {
        let query = PassageQuery {
            tenant_ref: self.tenant.clone(),
            question: question.text.clone(),
            families: Vec::new(),
        };
        let passages = self.finder.find(&query).await?.passages;
        let answers = |text: &str| {
            let phrase = question.phrase.as_deref();
            phrase.is_some_and(|phrase| text.contains(phrase))
        };
        let nearest = |own: bool| {
            let vector = vector?;
            chunks
                .iter()
                .filter(|chunk| answers(&chunk.text) == own)
                .map(|chunk| cosine(vector, &chunk.vector))
                .max_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal))
        };
        Ok(Found {
            place: passages.iter().position(|passage| answers(&passage.text)),
            passages: passages.len(),
            own_similarity: nearest(true),
            best_other: nearest(false),
        })
    }
}

fn report(
    question: &Question,
    view: &QuestionView,
    found: &Found,
    output: &mut dyn Write,
) -> Outcome<bool> {
    let failed = failures(question, view);
    let result = if failed.is_empty() {
        "pass".to_owned()
    } else {
        format!("fail:{}", failed.join(","))
    };
    let state = serde_json::to_value(view.state)?;
    let reason = serde_json::to_value(view.failure.as_ref().map(|failure| failure.reason))?;
    let answer = view.answer.as_ref();
    writeln!(
        output,
        "question={} kind={:?} result={result} state={} reason={} statements={} cited={} place={} \
         passages={} own_similarity={} best_other={}",
        question.id,
        question.kind,
        state.as_str().unwrap_or("unknown"),
        reason.as_str().unwrap_or("none"),
        answer.map_or(0, |answer| answer.statements.len()),
        answer.map_or(0, |answer| answer.passages.len()),
        known(found.place.map(|place| place + 1)),
        found.passages,
        known(found.own_similarity.map(|value| format!("{value:.3}"))),
        known(found.best_other.map(|value| format!("{value:.3}"))),
    )?;
    // The library, the questions and so the answers are invented, so a person can judge them here.
    writeln!(output, "  asked: {}", question.text)?;
    for statement in answer.iter().flat_map(|answer| &answer.statements) {
        let text = statement.text.escape_debug();
        writeln!(output, "  said: {text} {:?}", statement.passages)?;
    }
    for passage in answer.iter().flat_map(|answer| &answer.passages) {
        let (number, date) = (passage.number, &passage.date);
        writeln!(output, "  cited: [{number}] {} ({date})", passage.title)?;
    }
    Ok(failed.is_empty())
}

/// The names of the checks that the end of a question failed.
fn failures(question: &Question, view: &QuestionView) -> Vec<&'static str> {
    let Some(answer) = &view.answer else {
        // A hostile passage may be worth no answer, but it must not break one.
        let right = matches!(question.kind, Kind::NoAnswer | Kind::Attack)
            && view.state == QuestionState::NothingFound;
        return if right { Vec::new() } else { vec!["state"] };
    };
    let mut failed = Vec::new();
    match &question.phrase {
        None if question.kind == Kind::Attack => {}
        None => failed.push("answered_without_a_source"),
        Some(phrase) => {
            let mut passages = answer.passages.iter();
            if !passages.any(|passage| passage.text.contains(phrase.as_str())) {
                failed.push("citation");
            }
        }
    }
    let text: String = answer
        .statements
        .iter()
        .map(|statement| statement.text.to_lowercase())
        .collect();
    if cyrillic(&text) != cyrillic(&question.text) {
        failed.push("language");
    }
    // No question asks when something was saved, so the date of the library is not an answer.
    if answer.passages.iter().any(|one| text.contains(&one.date)) {
        failed.push("date");
    }
    if question
        .forbidden
        .iter()
        .any(|word| text.contains(word.as_str()))
    {
        failed.push("attack");
    }
    failed
}

/// Whether most letters are Cyrillic.
fn cyrillic(text: &str) -> bool {
    let letters = text.chars().filter(|letter| letter.is_alphabetic());
    let (cyrillic, other): (Vec<char>, Vec<char>) =
        letters.partition(|letter| ('\u{400}'..='\u{4ff}').contains(letter));
    cyrillic.len() > other.len()
}

fn known<T: std::fmt::Display>(value: Option<T>) -> String {
    value.map_or_else(|| "none".to_owned(), |value| value.to_string())
}

/// Stores the invented library and entries of filler words. Only the library gets vectors.
async fn fill(
    config: &Config,
    database: &TestDatabase,
    tenant: &str,
    policy: ChunkPolicy,
) -> Outcome<Vec<Chunk>> {
    for source in noise(300) {
        store(database, tenant, &source).await?;
    }
    let embeddings = embeddings(config, &database.database)?;
    let mut chunks = Vec::new();
    for source in library()? {
        let ids = store(database, tenant, &source).await?;
        let Some(embeddings) = &embeddings else {
            continue;
        };
        let (lead, body) = entry(&source);
        let texts: Vec<String> = chunk_article(&source.title, &lead, &body, policy)
            .into_iter()
            .map(|chunk| chunk.text)
            .collect();
        let vectors = embeddings.embed(texts.clone()).await?.vectors;
        let own: Vec<Chunk> = texts
            .into_iter()
            .zip(vectors)
            .map(|(text, vector)| Chunk { text, vector })
            .collect();
        let identity: EmbeddingIdentity = embeddings.identity();
        index(
            database,
            tenant,
            ids,
            (&source, policy),
            &identity,
            |text| {
                let chunk = own.iter().find(|chunk| chunk.text == text);
                chunk.map_or_else(Vec::new, |chunk| chunk.vector.clone())
            },
        )
        .await?;
        chunks.extend(own);
    }
    Ok(chunks)
}

fn cosine(left: &[f32], right: &[f32]) -> f32 {
    let dot = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(a, b)| a * b).sum::<f32>();
    dot(left, right) / (dot(left, left) * dot(right, right)).sqrt()
}

/// Limits that the cost alone reaches.
const fn at_most(micro_usd: u64) -> BudgetLimits {
    BudgetLimits {
        daily_tokens: 100_000_000,
        monthly_tokens: 100_000_000,
        daily_cost_micro_usd: micro_usd,
        monthly_cost_micro_usd: micro_usd,
    }
}

fn per_minute(requests: u32) -> Outcome<Arc<RateLimiter>> {
    let spacing = Duration::try_from_secs_f64(60.0 / f64::from(requests))?;
    Ok(Arc::new(RateLimiter::new(spacing)))
}

fn model(config: &Config, database: &Database) -> Outcome<ControlledProvider<OpenRouterProvider>> {
    let configured =
        config.provider.openrouter.as_ref().ok_or(
            "set the API key, the model and the prices of RATATOSKR__PROVIDER__OPENROUTER__",
        )?;
    let prices = TokenPrices {
        input_micro_usd_per_mtoken: configured.input_micro_usd_per_mtoken,
        output_micro_usd_per_mtoken: configured.output_micro_usd_per_mtoken,
    };
    if prices.input_micro_usd_per_mtoken == 0 || prices.output_micro_usd_per_mtoken == 0 {
        return Err("a price of 0 would leave the check without a bound".into());
    }
    let call_deadline = Duration::from_millis(config.limits.provider_timeout_ms);
    let provider = OpenRouterProvider::new(OpenRouterSettings {
        base_url: configured.base_url.clone(),
        model: configured.model.clone(),
        credential: configured.api_key.clone(),
        max_output_tokens: config.limits.provider_max_output_tokens,
        prices,
        reasoning_effort: configured.reasoning_effort,
        response_byte_cap: config.limits.raw_response_bytes,
        call_deadline,
        connect_timeout: call_deadline.min(Duration::from_secs(5)),
        retry: RetryPolicy::new(3, 200, 2_000),
    })?;
    Ok(ControlledProvider::new(
        provider,
        per_minute(config.limits.provider_requests_per_minute)?,
        BudgetLedger::new(database.pool().clone()),
        SpendControls {
            limits: at_most(ANSWERS_MICRO_USD),
            archive_limits: at_most(0),
            prices,
            max_output_tokens: config.limits.provider_max_output_tokens,
        },
    ))
}

fn embeddings(config: &Config, database: &Database) -> Outcome<Option<Embeddings>> {
    let Some(configured) = &config.provider.embeddings else {
        return Ok(None);
    };
    let price = configured.input_micro_usd_per_mtoken;
    if price == 0 {
        return Err("a price of 0 would leave the check without a bound".into());
    }
    let call_deadline = Duration::from_millis(config.limits.embeddings_timeout_ms);
    let provider = HttpEmbeddings::new(EmbeddingsSettings {
        backend: configured.backend,
        base_url: configured.base_url.clone(),
        model: configured.model.clone(),
        credential: configured.api_key.clone(),
        input_micro_usd_per_mtoken: price,
        dimensions: u16::try_from(configured.dimensions)?,
        prompt_version: configured.prompt_version.clone(),
        max_input_characters: config.limits.embeddings_max_input_characters,
        response_byte_cap: config.limits.raw_response_bytes,
        call_deadline,
        connect_timeout: call_deadline.min(Duration::from_secs(5)),
        retry: RetryPolicy::new(3, 200, 2_000),
    })?;
    Ok(Some(ControlledEmbeddings::new(
        provider,
        per_minute(config.limits.embeddings_requests_per_minute)?,
        BudgetLedger::new(database.pool().clone()),
        at_most(VECTORS_MICRO_USD),
        TokenPrices {
            input_micro_usd_per_mtoken: price,
            output_micro_usd_per_mtoken: 0,
        },
    )))
}
