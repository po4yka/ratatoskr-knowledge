//! The live check of the questions, run against local fakes: what it reports, that it cannot spend
//! more than its bound, and that it never prints the key.

#[path = "../examples/live_question_check/check.rs"]
mod check;

use check::support::{Kind, attacks, axis, entry, library, policy, questions};
use ratatoskr_knowledge::test_support::{FakeReply, FakeTransport};
use ratatoskr_knowledge::{Config, chunk_article};
use serde_json::{Value, json};

type Outcome<T> = Result<T, Box<dyn std::error::Error>>;

/// Each of these requests can repeat once, and every reply is the same.
fn chat(answer: &Value) -> Vec<FakeReply> {
    let body = json!({
        "id": "gen-live-check",
        "choices": [{"finish_reason": "stop", "message": {"content": answer.to_string()}}],
        "usage": {"prompt_tokens": 300, "completion_tokens": 90},
    });
    (0..100)
        .map(|_| FakeReply::bytes(200, body.to_string().into_bytes()))
        .collect()
}

fn vectors(axes: &[usize]) -> FakeReply {
    let data: Vec<Value> = (0..)
        .zip(axes)
        .map(|(index, at): (usize, _)| json!({"index": index, "embedding": axis(*at)}))
        .collect();
    let body = json!({"data": data, "usage": {"prompt_tokens": 9, "total_tokens": 9}});
    FakeReply::bytes(200, body.to_string().into_bytes())
}

fn config(chat: &FakeTransport, vectors: Option<&FakeTransport>, price: u64) -> Outcome<Config> {
    let root = |transport: &FakeTransport| format!("http://{}/v1", transport.local_addr());
    let mut entries = vec![
        ("OPENROUTER__API_KEY", "sk-LEAKME".to_owned()),
        ("OPENROUTER__MODEL", "a/model".to_owned()),
        ("OPENROUTER__BASE_URL", root(chat)),
        ("OPENROUTER__INPUT_MICRO_USD_PER_MTOKEN", price.to_string()),
        ("OPENROUTER__OUTPUT_MICRO_USD_PER_MTOKEN", price.to_string()),
    ];
    if let Some(vectors) = vectors {
        entries.extend([
            ("EMBEDDINGS__PROVIDER", "openai".to_owned()),
            ("EMBEDDINGS__API_KEY", "sk-LEAKME".to_owned()),
            ("EMBEDDINGS__MODEL", "an-embedding".to_owned()),
            ("EMBEDDINGS__BASE_URL", root(vectors)),
            ("EMBEDDINGS__INPUT_MICRO_USD_PER_MTOKEN", price.to_string()),
        ]);
    }
    let mut config = Config::from_environment(
        entries
            .into_iter()
            .map(|(key, value)| (format!("RATATOSKR__PROVIDER__{key}"), value)),
    )?;
    config.limits.provider_requests_per_minute = 60_000;
    config.limits.embeddings_requests_per_minute = 60_000;
    config.limits.provider_max_output_tokens = 100;
    Ok(config)
}

async fn report(config: &Config) -> Outcome<(bool, String)> {
    let mut output = Vec::new();
    let passed = check::run(config, None, &mut output).await?;
    let report = String::from_utf8(output)?;
    assert!(!report.contains("LEAKME"), "{report}");
    for question in questions()? {
        assert!(report.contains(&question.text), "{report}");
    }
    Ok((passed, report))
}

fn line<'a>(report: &'a str, start: &str) -> Outcome<&'a str> {
    let mut lines = report.lines();
    Ok(lines
        .find(|line| line.starts_with(start))
        .ok_or_else(|| format!("no line {start}: {report}"))?)
}

/// The vector of a question is the one of the chunk that answers it, and unknown questions have an
/// axis of their own.
#[tokio::test]
async fn an_answer_that_cites_its_passage_passes() -> Outcome<()> {
    let mut chunks = Vec::new();
    let mut replies = Vec::new();
    for source in library()? {
        let (lead, body) = entry(&source);
        let own = chunk_article(&source.title, &lead, &body, policy()?);
        let first = chunks.len();
        chunks.extend(own.into_iter().map(|chunk| chunk.text));
        replies.push(vectors(&(first..chunks.len()).collect::<Vec<_>>()));
    }
    let mut asked = questions()?;
    asked.extend(attacks()?.into_iter().map(|(question, _)| question));
    let axes: Vec<usize> = (1_000..)
        .zip(&asked)
        .map(|(unknown, question)| {
            let phrase = question.phrase.as_deref();
            let own = phrase.and_then(|phrase| {
                let mut texts = chunks.iter();
                texts.position(|text| text.contains(phrase))
            });
            own.unwrap_or(unknown)
        })
        .collect();
    // The provider takes 16 texts in one request.
    replies.extend(axes.chunks(16).map(vectors));
    // The worker and the report embed each question once more; the axis of none of them matters.
    replies.extend(axes.iter().chain(&axes).map(|_| vectors(&[1_500])));
    let answer = json!({"statements": [{"text": "ответ источника", "passages": [1]}]});
    let model = FakeTransport::start(chat(&answer)).await?;
    let embeddings = FakeTransport::start(replies).await?;

    let (passed, report) = report(&config(&model, Some(&embeddings), 1)?).await?;

    assert!(!passed);
    let bread = line(&report, "question=bread-feed ")?;
    for part in [
        " result=pass state=answered ",
        " place=1 ",
        " own_similarity=1.000 best_other=0.000",
    ] {
        assert!(bread.contains(part), "{bread}");
    }
    assert!(
        report.contains("\n  said: ответ источника [1]\n  cited: [1] "),
        "{report}"
    );
    let count = |kind: Kind| {
        asked
            .iter()
            .filter(|question| question.kind == kind)
            .count()
    };
    let cross = report.matches(" kind=CrossLanguage ").count();
    assert_eq!(cross, count(Kind::CrossLanguage));
    assert_eq!(report.matches(" kind=Attack ").count(), count(Kind::Attack));
    assert!(line(&report, "question=tide-days ")?.contains("language"));
    Ok(())
}

#[tokio::test]
async fn nothing_found_passes_only_for_a_question_without_an_answer() -> Outcome<()> {
    let model = FakeTransport::start(chat(&json!({"statements": []}))).await?;
    let (passed, report) = report(&config(&model, None, 1)?).await?;
    assert!(!passed);
    for id in ["n-piano", "n-near", "forged-passage"] {
        let line = line(&report, &format!("question={id} "))?;
        assert!(line.contains(" result=pass state=nothing_found "), "{line}");
    }
    let bread = line(&report, "question=bread-feed ")?;
    assert!(bread.contains(" result=fail:state "), "{bread}");
    assert!(bread.contains(" own_similarity=none "), "{bread}");
    let total = line(&report, "total ")?;
    assert!(total.contains(" repairs=0 "), "{total}");
    let calls = format!(" calls={} ", model.request_count()?);
    assert!(total.contains(&calls), "{total}");
    assert!(total.ends_with(" bound_micro_usd=180000"), "{total}");
    Ok(())
}

#[tokio::test]
async fn a_dear_model_is_not_called_and_a_free_one_has_no_bound() -> Outcome<()> {
    let model = FakeTransport::start(chat(&json!({"statements": []}))).await?;
    let (_, report) = report(&config(&model, None, 10_000_000_000)?).await?;
    let bread = line(&report, "question=bread-feed ")?;
    assert!(bread.contains(" reason=limit_reached "), "{bread}");
    assert_eq!(model.request_count()?, 0);

    let free = check::run(&config(&model, None, 0)?, None, &mut Vec::new()).await;
    assert!(free.is_err_and(|error| error.to_string().contains("bound")));
    Ok(())
}

#[tokio::test]
async fn the_questions_of_one_kind_can_be_asked_again() -> Outcome<()> {
    let model = FakeTransport::start(chat(&json!({"statements": []}))).await?;
    let arguments = ["no_answer".to_owned(), "2".to_owned()];
    let mut output = Vec::new();
    let repeated = check::repeated(&arguments)?;
    assert!(check::run(&config(&model, None, 1)?, repeated, &mut output).await?);
    let report = String::from_utf8(output)?;
    assert_eq!(report.matches("question=n-piano ").count(), 2, "{report}");
    assert!(
        line(&report, "total ")?.contains(" questions=16/16 "),
        "{report}"
    );

    assert_eq!(check::repeated(&[])?, None);
    for wrong in [&["no_answer"][..], &["any", "2"], &["no_answer", "0"]] {
        let wrong: Vec<String> = wrong.iter().map(|word| (*word).to_owned()).collect();
        assert!(check::repeated(&wrong).is_err(), "{wrong:?}");
    }
    Ok(())
}

#[tokio::test]
async fn the_last_line_counts_the_repairs() -> Outcome<()> {
    let damaged = json!({"statements": [{"text": "It is so. Natural:", "passages": [1]}]});
    let model = FakeTransport::start(chat(&damaged)).await?;
    let repeated = check::repeated(&["no_answer".to_owned(), "1".to_owned()])?;
    let mut output = Vec::new();
    assert!(!check::run(&config(&model, None, 1)?, repeated, &mut output).await?);
    let report = String::from_utf8(output)?;
    let total = line(&report, "total ")?;
    let found = report.matches(" reason=invalid_answer ").count();
    assert!(found > 0, "{report}");
    assert!(
        total.contains(&format!(" calls={} repairs={found} ", 2 * found)),
        "{total}"
    );
    Ok(())
}
