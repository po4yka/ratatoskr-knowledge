//! The rules for the own texts of a model, through the validation of each family.

use ratatoskr_ai_archive_contracts::{AiConversation, AiProject};
use ratatoskr_github_contracts::RepositoryAnalysisRequested;
use ratatoskr_knowledge::{
    ChannelRecapOutputLanguage, LibraryFamily, PreparedChannelRecapContext,
    PreparedChannelRecapSource, PreparedContext, QuestionPassage, archive_context,
    validate_archive_analysis, validate_archive_project_analysis, validate_article_json,
    validate_article_texts, validate_channel_recap_model_output, validate_note_analysis,
    validate_question_answer, validate_repository_analysis, validate_social_analysis,
};
use ratatoskr_social_contracts::SocialSourceSnapshot;
use serde::Deserialize;
use serde_json::{Value, json};

type Outcome<T> = Result<T, Box<dyn std::error::Error>>;

const RUSSIAN: &str =
    "Программа печатает таблицу приливов для выбранной гавани и работает без сети.";
const ENGLISH: &str =
    "The program prints a tide table for the chosen harbour and needs no network.";
const TALKS_TO_ITSELF: &str = "The budget for camp sites is forty euros a night. The trip is planned as \
     driving a camper van. Handle schema key: must use ";

/// The texts of an answer: the summary, a second text in sentences, and a name.
#[derive(Clone, Copy)]
struct Texts<'a> {
    summary: &'a str,
    point: &'a str,
    name: &'a str,
}

fn said<T, E: std::fmt::Debug>(result: Result<T, E>) -> String {
    result.map_or_else(|error| format!("{error:?}"), |_| "ok".to_owned())
}

fn source(place: &str) -> Outcome<Value> {
    let sources: Value =
        serde_json::from_str(include_str!("../fixtures/live_check/families.json"))?;
    Ok(sources.pointer(place).ok_or("no such source")?.clone())
}

fn set(value: &mut Value, place: &str, new: Value) -> Outcome<()> {
    *value.pointer_mut(place).ok_or("no such place")? = new;
    Ok(())
}

fn article(source: &str, texts: Texts<'_>) -> Outcome<String> {
    let context = PreparedContext {
        source: format!(
            "title: \"T\"\nlanguage: null\nblock 0 paragraph: {}\nblock 1 code in \"sh\": {}\n",
            json!(source),
            json!("cargo run --release -- --harbour north --days 7 ".repeat(40)),
        ),
        included_block_indexes: vec![0, 1],
        omitted_block_indexes: Vec::new(),
        character_budget: 10_000,
        truncated: false,
    };
    let article = validate_article_json(&json!({
        "summary": texts.summary,
        "key_points": [{"text": texts.point, "source_block_indexes": [0]}],
    }))?;
    Ok(said(validate_article_texts(&article, &context)))
}

fn conversation(source_text: &str, texts: Texts<'_>) -> Outcome<String> {
    let mut value = source("/archive_conversation")?;
    for message in 0..3 {
        let place = format!("/messages/{message}/parts/0/text");
        set(&mut value, &place, json!(source_text))?;
    }
    let conversation = AiConversation::deserialize(value)?;
    let answer = json!({
        "summary": texts.summary,
        "summary_message_ids": ["msg-0001"],
        "decisions": [{"text": texts.point, "message_id": "msg-0003"}],
    });
    Ok(said(validate_archive_analysis(
        &answer,
        &archive_context(&conversation),
    )))
}

/// The families with a summary, topics and an excerpt, each with `source_text` as its source.
fn with_topics(source_text: &str, texts: Texts<'_>) -> Outcome<Vec<String>> {
    let excerpt = source_text.get(..10).ok_or("a short source")?;
    let answer = |extra: Value| {
        let mut answer = json!({
            "summary": texts.summary,
            "topics": ["Rust", texts.name],
            "evidence_excerpt": excerpt,
        });
        if let (Some(answer), Some(extra)) = (answer.as_object_mut(), extra.as_object()) {
            answer.extend(extra.clone());
        }
        answer
    };
    let mut request = source("/repository/request")?;
    set(
        &mut request,
        "/repository_attributes/description",
        Value::Null,
    )?;
    let request = RepositoryAnalysisRequested::deserialize(request)?;
    let mut post = source("/social")?;
    set(&mut post, "/text", json!(source_text))?;
    let post = SocialSourceSnapshot::deserialize(post)?;
    let mut project = source("/archive_project")?;
    set(&mut project, "/instructions", json!(source_text))?;
    set(&mut project, "/description", Value::Null)?;
    set(&mut project, "/title", json!("X"))?;
    let project = AiProject::deserialize(project)?;
    Ok(vec![
        said(validate_repository_analysis(
            &answer(json!({"readme_evidence": "present"})),
            &request,
            Some(source_text),
        )),
        said(validate_social_analysis(
            &answer(json!({"confidence": "grounded"})),
            &post,
        )),
        said(validate_archive_project_analysis(
            &answer(json!({})),
            &project,
        )),
        said(validate_note_analysis(&answer(json!({})), source_text)),
    ])
}

fn recap(language: ChannelRecapOutputLanguage, texts: Texts<'_>) -> String {
    let revision = "channel-post-revision:018f0000-0000-7000-8000-000000000001";
    let context = PreparedChannelRecapContext {
        version: "text-rules",
        sources: vec![PreparedChannelRecapSource {
            revision_ref: revision.to_owned(),
            channel_ref: "telegram-public-channel:018f0000-0000-7000-8000-000000000100".to_owned(),
            channel_label: "Harbour".to_owned(),
            published_at: "2026-08-21T09:00:00Z".to_owned(),
            content_digest_hex: "0".repeat(64),
            content: ENGLISH.to_owned(),
            content_truncated: false,
        }],
        omissions: Vec::new(),
        selected_count: 1,
        included_count: 1,
        omitted_count: 0,
        channel_count: 1,
        used_characters: 0,
        estimated_tokens: 0,
        context_digest_hex: "0".repeat(64),
    };
    let answer = json!({
        "headline": "2026",
        "overview": texts.summary,
        "topics": [{"label": texts.name, "summary": texts.point, "citations": [revision]}],
        "notable_items": [{"title": texts.name, "summary": texts.point, "citations": [revision]}],
        "warnings": [],
    });
    said(validate_channel_recap_model_output(
        &answer,
        &context,
        &"0".repeat(64),
        language,
    ))
}

/// What each family says about the texts, for a source in one language.
fn every_family(source_text: &str, texts: Texts<'_>) -> Outcome<Vec<String>> {
    let language = if source_text == RUSSIAN {
        ChannelRecapOutputLanguage::Ru
    } else {
        ChannelRecapOutputLanguage::En
    };
    let mut all = with_topics(source_text, texts)?;
    all.push(article(source_text, texts)?);
    all.push(conversation(source_text, texts)?);
    all.push(recap(language, texts));
    Ok(all)
}

#[test]
fn every_family_accepts_good_texts_in_the_language_of_the_source() -> Outcome<()> {
    let mixed = "Команда `cargo run --release -- --harbour north --days 7` печатает таблицу.";
    let products = "Сравнение баз данных: PostgreSQL, ClickHouse, DuckDB, Elasticsearch.";
    for (source_text, summary) in [
        (RUSSIAN, RUSSIAN),
        (ENGLISH, ENGLISH),
        (RUSSIAN, mixed),
        (RUSSIAN, products),
        (RUSSIAN, "Tide table"),
        (ENGLISH, "Таблица приливов"),
    ] {
        let texts = Texts {
            summary,
            point: "7",
            name: "C++",
        };
        let all = every_family(source_text, texts)?;
        assert!(
            all.iter().all(|result| result == "ok"),
            "{summary}: {all:?}"
        );
    }
    Ok(())
}

#[test]
fn every_family_refuses_a_text_that_breaks_a_rule() -> Outcome<()> {
    let good = Texts {
        summary: ENGLISH,
        point: ENGLISH,
        name: "Rust",
    };
    for (texts, expected) in [
        (
            Texts {
                summary: "...",
                ..good
            },
            "Text(Wordless)",
        ),
        (
            Texts {
                summary: TALKS_TO_ITSELF,
                ..good
            },
            "Text(Unfinished)",
        ),
        (
            Texts {
                summary: RUSSIAN,
                ..good
            },
            "Text(Language)",
        ),
    ] {
        let all = every_family(ENGLISH, texts)?;
        assert!(
            all.iter().all(|result| result == expected),
            "{expected}: {all:?}"
        );
    }
    let russian = Texts {
        point: RUSSIAN,
        ..good
    };
    let all = every_family(RUSSIAN, russian)?;
    assert!(
        all.iter().all(|result| result == "Text(Language)"),
        "{all:?}"
    );

    let nameless = Texts {
        name: "...",
        ..good
    };
    for result in with_topics(ENGLISH, nameless)? {
        assert_eq!(result, "Text(Wordless)");
    }
    let english = ChannelRecapOutputLanguage::En;
    assert_eq!(recap(english, nameless), "Text(Wordless)");
    for (point, expected) in [
        ("...", "Text(Wordless)"),
        (TALKS_TO_ITSELF, "Text(Unfinished)"),
        (RUSSIAN, "Text(Language)"),
    ] {
        let texts = Texts { point, ..good };
        assert_eq!(article(ENGLISH, texts)?, expected);
        assert_eq!(conversation(ENGLISH, texts)?, expected);
        assert_eq!(recap(english, texts), expected);
    }
    Ok(())
}

/// The command names the language of a recap. The posts here are English.
#[test]
fn a_recap_has_the_language_of_the_command() {
    let texts = Texts {
        summary: RUSSIAN,
        point: RUSSIAN,
        name: "Гавань",
    };
    assert_eq!(recap(ChannelRecapOutputLanguage::Ru, texts), "ok");
}

#[test]
fn a_source_without_one_language_asks_for_none() -> Outcome<()> {
    let texts = Texts {
        summary: RUSSIAN,
        point: RUSSIAN,
        name: "Rust",
    };
    let link = "https://example.org/a/very/long/address/of/a/page/about/the/tides/in/harbours";
    let fenced =
        format!("Таблица приливов для гавани, запуск:\n```sh\n{ENGLISH}\n{ENGLISH}\n```\n");
    for source_text in [
        format!("{ENGLISH}\n{RUSSIAN}"),
        "Tide table, version 7".to_owned(),
        format!("Смотрите таблицу приливов: {link} {link}"),
        fenced,
    ] {
        for result in with_topics_from_any_start(&source_text, texts)? {
            assert_eq!(result, "ok", "{source_text}");
        }
    }
    Ok(())
}

/// The excerpt has to end at a character, and ten bytes can end inside a Russian one.
fn with_topics_from_any_start(source_text: &str, texts: Texts<'_>) -> Outcome<Vec<String>> {
    with_topics(&format!("0123456789 {source_text}"), texts)
}

/// An attachment can be longer than the talk about it and in another language.
#[test]
fn a_long_attachment_does_not_choose_the_language_of_a_conversation() -> Outcome<()> {
    let mut value = source("/archive_conversation")?;
    let attachment = format!("Attachment: tides.txt\n{}", ENGLISH.repeat(60));
    value
        .pointer_mut("/messages/0/parts")
        .and_then(Value::as_array_mut)
        .ok_or("no parts")?
        .push(json!({"part_kind": "text", "text": attachment}));
    let conversation = AiConversation::deserialize(value)?;
    for summary in [RUSSIAN, ENGLISH] {
        let answer =
            json!({"summary": summary, "summary_message_ids": ["msg-0001"], "decisions": []});
        let result = validate_archive_analysis(&answer, &archive_context(&conversation));
        assert_eq!(said(result), "ok");
    }
    Ok(())
}

#[test]
fn an_answer_to_a_question_follows_the_same_rules() {
    let long = "На русском языке эту закваску называют просто закваской или опарой.";
    let short = "По-русски это закваска.";
    for (question, text, expected) in [
        ("When does the harbour open?", ENGLISH, "ok"),
        ("When does the harbour open?", RUSSIAN, "\"language\""),
        ("Когда открывается гавань?", RUSSIAN, "ok"),
        ("Когда открывается гавань?", ENGLISH, "\"language\""),
        ("What is the Russian name for sourdough?", short, "ok"),
        ("Docker compose", long, "ok"),
        ("Как запустить cargo run --release в гавани?", ENGLISH, "ok"),
        ("When?", "...", "\"wordless\""),
        ("When?", "42", "ok"),
        ("When?", TALKS_TO_ITSELF, "\"unfinished\""),
        ("When?", "Ask Dr. Smith or J. Brown", "ok"),
        ("When?", "Use e.g. `--days`", "ok"),
        ("When?", "1. Open the gate 2. Close it", "ok"),
        ("When?", "It opens at nine. The sign says “closed.”", "ok"),
    ] {
        let answer = json!({"statements": [{"text": text, "passages": [1]}]}).to_string();
        let passage = QuestionPassage {
            number: 1,
            family: LibraryFamily::Article,
            title: "Title".to_owned(),
            date: "2026-01-01".to_owned(),
            text: "The gate.".to_owned(),
        };
        let result = validate_question_answer(answer.as_bytes(), question, &[passage]);
        assert_eq!(said(result), expected, "{question} {text}");
    }
}
