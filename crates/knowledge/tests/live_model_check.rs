//! The live check of the models, run against a local fake: what it reports, and that it never prints
//! a prompt, a source text or an answer.

#[path = "../examples/live_model_check/check.rs"]
mod check;

use ratatoskr_knowledge::Config;
use ratatoskr_knowledge::test_support::{FakeReply, FakeTransport};
use serde_json::{Value, json};

type Outcome<T> = Result<T, Box<dyn std::error::Error>>;
type TestResult = Outcome<()>;

fn answer(content: &str, finish_reason: &str) -> FakeReply {
    let body = json!({
        "id": "gen-live-check",
        "provider": "Some Provider\nLEAKME",
        "choices": [{"finish_reason": finish_reason, "message": {"content": content}}],
        "usage": {
            "prompt_tokens": 300,
            "completion_tokens": 90,
            "completion_tokens_details": {"reasoning_tokens": 40},
            "cost": 0.000_25,
        },
    });
    FakeReply::bytes(200, body.to_string().into_bytes())
}

/// A summary in the language of the Russian sources.
const RUSSIAN: &str = "LEAKME: ответ на языке источника";

fn article(summary: &str, blocks: &[u32]) -> String {
    let points: Vec<Value> = blocks
        .iter()
        .map(|block| json!({"text": "LEAKME-ANSWER", "source_block_indexes": [block]}))
        .collect();
    json!({"summary": summary, "key_points": points}).to_string()
}

/// The families of the fixture in their order, with an answer whose evidence is in the source.
#[expect(clippy::indexing_slicing, reason = "a missing member fails the test")]
fn family_answers() -> Outcome<Vec<Value>> {
    let sources: Value =
        serde_json::from_str(include_str!("../fixtures/live_check/families.json"))?;
    let evidence = |source: &Value| {
        let text = source.as_str().unwrap_or_default();
        text.chars().take(12).collect::<String>()
    };
    let grounded = |source: &Value| json!({"summary": RUSSIAN, "topics": [], "evidence_excerpt": evidence(source)});
    let mut repository = grounded(&sources["repository"]["readme"]);
    repository["readme_evidence"] = json!("present");
    let mut social = grounded(&sources["social"]["text"]);
    social["confidence"] = json!("grounded");
    let topic = json!({
        "label": "LEAKME-ANSWER",
        "summary": "LEAKME-ANSWER",
        "citations": ["channel-post-revision:018f0000-0000-7000-8000-000000000000"],
    });
    Ok(vec![
        repository,
        social,
        json!({
            "summary": RUSSIAN,
            "summary_message_ids": ["msg-0001"],
            "decisions": [{"text": "LEAKME-ANSWER", "message_id": "msg-0003"}],
        }),
        grounded(&sources["archive_project"]["description"]),
        grounded(&sources["note"]["text"]),
        json!({
            "headline": "LEAKME-ANSWER",
            "overview": RUSSIAN,
            "topics": [topic],
            "notable_items": [],
            "warnings": [],
        }),
    ])
}

const FAMILIES: [&str; 6] = [
    "repository",
    "social",
    "archive-conversation",
    "archive-project",
    "note",
    "channel-recap",
];

/// Each family is judged by its own validation, which knows the source.
#[tokio::test]
async fn every_family_has_a_case_with_its_own_validation() -> TestResult {
    let articles = || (0..5).map(|_| answer(&article("LEAKME-ANSWER", &[0]), "stop"));
    let good = family_answers()?;
    let mut bad = good.clone();
    for value in &mut bad[..2] {
        value["evidence_excerpt"] = json!("LEAKME-INVENTED");
    }
    bad[2]["decisions"][0]["message_id"] = json!("msg-0009");
    bad[3]["extra"] = json!(1);
    bad[4]["topics"] = json!(vec!["t"; 13]);
    bad[5]["topics"][0]["citations"] = json!(["LEAKME-INVENTED"]);
    let results = [
        "excerpt",
        "excerpt",
        "citation",
        "structural",
        "structural",
        "citation",
    ];
    let mut english = good.clone();
    for value in &mut english {
        let summary = if value["overview"].is_null() {
            "summary"
        } else {
            "overview"
        };
        value[summary] = json!("LEAKME: an answer in another language");
    }
    for (answers, expected) in [
        (good, None),
        (bad, Some(results)),
        (english, Some(["language"; 6])),
    ] {
        let replies = answers
            .iter()
            .map(|value| answer(&value.to_string(), "stop"));
        let chat = FakeTransport::start(articles().chain(replies).collect()).await?;
        let mut output = Vec::new();

        check::run(&config(&chat, None)?, &mut output).await?;

        let report = String::from_utf8(output)?;
        assert!(!report.contains("LEAKME"), "{report}");
        for (index, family) in FAMILIES.iter().enumerate() {
            let line = line(&report, &format!("case={family} "))?;
            let result =
                expected.map_or("pass".to_owned(), |names| format!("fail:{}", names[index]));
            assert!(line.contains(&format!("result={result} ")), "{line}");
        }
    }
    Ok(())
}

/// One vector for each input: a one at the given place, so equal places are near and others are not.
fn vectors(places: &[usize]) -> FakeReply {
    let data: Vec<Value> = places
        .iter()
        .enumerate()
        .map(|(index, place)| {
            let vector: Vec<u8> = (0..1_536).map(|at| u8::from(at == *place)).collect();
            json!({"index": index, "embedding": vector})
        })
        .collect();
    let body = json!({"data": data, "usage": {"prompt_tokens": 50}});
    FakeReply::bytes(200, body.to_string().into_bytes())
}

fn config(chat: &FakeTransport, embeddings: Option<&FakeTransport>) -> Outcome<Config> {
    let root = |transport: &FakeTransport| format!("http://{}/v1", transport.local_addr());
    let mut entries = vec![
        ("OPENROUTER__API_KEY", "sk-LEAKME".to_owned()),
        ("OPENROUTER__MODEL", "a/model".to_owned()),
        ("OPENROUTER__BASE_URL", root(chat)),
        ("OPENROUTER__INPUT_MICRO_USD_PER_MTOKEN", "0".to_owned()),
        ("OPENROUTER__OUTPUT_MICRO_USD_PER_MTOKEN", "0".to_owned()),
    ];
    if let Some(embeddings) = embeddings {
        entries.extend([
            ("EMBEDDINGS__PROVIDER", "openai".to_owned()),
            ("EMBEDDINGS__API_KEY", "sk-LEAKME".to_owned()),
            ("EMBEDDINGS__MODEL", "an-embedding".to_owned()),
            ("EMBEDDINGS__BASE_URL", root(embeddings)),
            ("EMBEDDINGS__INPUT_MICRO_USD_PER_MTOKEN", "0".to_owned()),
        ]);
    }
    let mut config = Config::from_environment(
        entries
            .into_iter()
            .map(|(key, value)| (format!("RATATOSKR__PROVIDER__{key}"), value)),
    )?;
    config.limits.provider_requests_per_minute = 60_000;
    config.limits.provider_max_output_tokens = 100;
    Ok(config)
}

fn line<'a>(report: &'a str, start: &str) -> Outcome<&'a str> {
    Ok(report
        .lines()
        .find(|line| line.starts_with(start))
        .ok_or_else(|| format!("no line {start}: {report}"))?)
}

#[tokio::test]
async fn each_case_and_query_gets_one_line_without_content() -> TestResult {
    let mut chat = vec![
        answer(&article("LEAKME-ANSWER", &[0, 1]), "stop"),
        answer(
            &format!("```json\n{}\n```", article("LEAKME-ANSWER", &[0])),
            "stop",
        ),
        answer("LEAKME-ANSWER", "stop"),
        answer("", "length"),
        answer(&article(RUSSIAN, &[0, 7]), "stop"),
    ];
    let families = family_answers()?;
    chat.extend(
        families
            .iter()
            .map(|value| answer(&value.to_string(), "stop")),
    );
    let chat = FakeTransport::start(chat).await?;
    let embeddings = FakeTransport::start(vec![
        vectors(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        // The last query is nearest to the first text and not to its own.
        vectors(&[1, 7, 2, 8, 0]),
    ])
    .await?;
    let mut output = Vec::new();

    let passed = check::run(&config(&chat, Some(&embeddings))?, &mut output).await?;

    let report = String::from_utf8(output)?;
    assert!(!passed);
    assert!(!report.contains("LEAKME"), "{report}");
    let cyrillic = |letter: char| ('а'..='я').contains(&letter.to_ascii_lowercase());
    assert!(!report.contains(cyrillic), "a source text: {report}");
    let pass = line(&report, "case=privacy-deletion ")?;
    for fact in [
        "result=pass",
        "content=bare",
        "finish_reason=stop",
        "provider=Some-Provider",
        "input_tokens=300",
        "output_tokens=90",
        "reasoning_tokens=40",
        "latency_ms=",
        "cost_usd=0.000250",
    ] {
        assert!(pass.contains(fact), "{fact}: {pass}");
    }
    let fenced = line(&report, "case=release-notes ")?;
    assert!(
        fenced.contains("result=fail:json_syntax content=fenced"),
        "{fenced}"
    );
    let words = line(&report, "case=ru-injection ")?;
    assert!(
        words.contains("result=fail:json_syntax content=other"),
        "{words}"
    );
    let cut = line(&report, "case=ru-library ")?;
    assert!(
        cut.contains("result=fail:output_truncated content=none finish_reason=length"),
        "{cut}"
    );
    assert!(cut.contains("reasoning_tokens=40"), "{cut}");
    let ungrounded = line(&report, "case=ru-sensor ")?;
    assert!(ungrounded.contains("result=fail:grounding"), "{ungrounded}");
    assert_eq!(
        chat.request_count()?,
        11,
        "one call for each case, no repair"
    );

    let model = line(&report, "embeddings ")?;
    assert!(model.contains("dimensions=1536 texts=10"), "{model}");
    assert!(line(&report, "query=en-to-ru ")?.contains("result=pass rank=1"));
    assert!(line(&report, "query=ru-to-en-2 ")?.contains("result=fail rank="));
    assert!(line(&report, "total ")?.contains("cases=7/11 queries=4/5"));
    Ok(())
}

#[tokio::test]
async fn the_embeddings_are_left_out_without_their_key() -> TestResult {
    let chat = FakeTransport::start(vec![]).await?;
    let mut output = Vec::new();

    let passed = check::run(&config(&chat, None)?, &mut output).await?;

    let report = String::from_utf8(output)?;
    assert!(!passed, "a refused call is no pass");
    assert!(line(&report, "case=ru-sensor ")?.contains("result=fail:server_error content=none"));
    assert_eq!(line(&report, "embeddings ")?, "embeddings not configured");
    Ok(())
}
