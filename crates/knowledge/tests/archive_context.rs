//! The bounded context and the search text of an archived conversation.

use std::time::Duration;

use ratatoskr_ai_archive_contracts::AiConversation;
use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::test_support::archive::conversation_from_json;
use ratatoskr_knowledge::{
    ARCHIVE_CONTEXT_CHARACTERS, BlobStore, FamilyPipeline, FamilyValidationError, ProviderResponse,
    ProviderUsage, ScriptedProvider, archive_context, validate_archive_analysis,
};
use serde_json::json;

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// A conversation whose message `m-N` has the given text parts.
fn conversation(messages: &[&[&str]]) -> Result<AiConversation, Box<dyn std::error::Error>> {
    let messages: Vec<_> = (1..)
        .zip(messages)
        .map(|(number, parts)| {
            let parts: Vec<_> = parts
                .iter()
                .map(|text| json!({"part_kind": "text", "text": text}))
                .collect();
            json!({
                "external_message_id": format!("m-{number}"),
                "author_role": if number % 2 == 1 { "user" } else { "assistant" },
                "parts": parts,
                "parser_name": "claude_export", "parser_version": "2026.12.1"
            })
        })
        .collect();
    conversation_from_json(
        &json!({
            "ai_conversation_id": "018f0000-0000-7000-8000-000000000403",
            "provider": "claude",
            "owner": "user:018f0000-0000-7000-8000-000000000005",
            "title": "Plans",
            "messages": messages,
            "content_digest": {"algorithm": "sha256", "hex": "0".repeat(64)},
            "parser_name": "claude_export", "parser_version": "2026.12.1"
        })
        .to_string(),
    )
}

fn whole(conversation: &AiConversation) -> Vec<bool> {
    archive_context(conversation).whole_messages().collect()
}

#[test]
fn a_short_conversation_goes_out_in_order_and_whole() -> TestResult {
    let conversation = conversation(&[&["Question?"], &["Answer.", "More."], &[]])?;

    let context = archive_context(&conversation);

    assert_eq!(
        context.source,
        "family: ai_archive\nconversation_id: 018f0000-0000-7000-8000-000000000403\n\
         message_id: m-1\nrole: user\ntext: Question?\n\
         message_id: m-2\nrole: assistant\ntext: Answer.\ntext: More.\n\
         message_id: m-3\nrole: user\n"
    );
    assert_eq!(whole(&conversation), [true, true, true]);
    Ok(())
}

#[test]
fn the_own_text_of_all_messages_comes_before_the_attachments() -> TestResult {
    let conversation = conversation(&[
        &["Read this.", "Attachment: plan.txt\nStep one."],
        &["Attachment without a name\nStep two."],
        &["Attachments are fine."],
    ])?;

    let source = archive_context(&conversation).source;

    let messages = source
        .split_once("message_id: m-1\n")
        .ok_or("no first message")?
        .1;
    assert_eq!(
        messages,
        "role: user\ntext: Read this.\n\
         message_id: m-2\nrole: assistant\n\
         message_id: m-3\nrole: user\ntext: Attachments are fine.\n\
         attachment of message_id: m-1\nAttachment: plan.txt\nStep one.\n\
         attachment of message_id: m-2\nAttachment without a name\nStep two.\n"
    );
    Ok(())
}

#[test]
fn a_long_attachment_is_cut_and_the_own_text_is_kept() -> TestResult {
    let long = format!("Attachment: book.txt\n{}", "\u{e9}".repeat(32_000));
    let conversation = conversation(&[
        &["Read it.", &long, &long, &long, &long],
        &["Done."],
        &["And this?", "Attachment: note.txt\nLate note."],
        &["The last word."],
    ])?;

    let context = archive_context(&conversation);

    let characters = context.source.chars().count();
    assert!(characters <= ARCHIVE_CONTEXT_CHARACTERS, "{characters}");
    assert!(
        characters > ARCHIVE_CONTEXT_CHARACTERS - 200,
        "{characters}"
    );
    for text in [
        "Read it.",
        "Done.",
        "And this?",
        "The last word.",
        "Attachment: book.txt",
    ] {
        assert!(context.source.contains(text), "{text}");
    }
    assert!(!context.source.contains("Late note."));
    assert!(
        context
            .source
            .ends_with("\n[the rest of the attachments is left out here]\n")
    );
    assert_eq!(whole(&conversation), [false, true, false, true]);
    assert!(context.has("m-3"), "its own text can be cited");
    Ok(())
}

#[test]
fn a_long_conversation_keeps_its_beginning_and_its_end() -> TestResult {
    let texts: Vec<String> = (1..=300)
        .map(|number| format!("<{number}> {}", "word ".repeat(200)))
        .collect();
    let messages: Vec<Vec<&str>> = texts.iter().map(|text| vec![text.as_str()]).collect();
    let messages: Vec<&[&str]> = messages.iter().map(Vec::as_slice).collect();
    let conversation = conversation(&messages)?;

    let context = archive_context(&conversation);

    let characters = context.source.chars().count();
    assert!(characters <= ARCHIVE_CONTEXT_CHARACTERS, "{characters}");
    assert!(
        characters > ARCHIVE_CONTEXT_CHARACTERS - 200,
        "{characters}"
    );
    let (beginning, end) = context
        .source
        .split_once("[a part of the conversation is left out here]\n")
        .ok_or("the context must say that a part is missing")?;
    assert!(beginning.contains("<1> ") && beginning.contains("<40> "));
    assert!(end.contains("<260> ") && end.contains("<300> "));
    assert!(!context.source.contains("<150> "));
    assert!(
        end.starts_with("message_id: m-"),
        "each text has its message"
    );
    let whole = whole(&conversation);
    assert_eq!((whole.first(), whole.last()), (Some(&true), Some(&true)));
    assert_eq!(whole.get(149), Some(&false));

    let answer = |message_id: &str| json!({"summary": "Plans.", "summary_message_ids": [message_id], "decisions": []});
    assert!(validate_archive_analysis(&answer("m-300"), &context).is_ok());
    assert_eq!(
        validate_archive_analysis(&answer("m-150"), &context),
        Err(FamilyValidationError::Citation),
        "the model did not receive this message"
    );
    Ok(())
}

#[test]
fn one_long_message_keeps_both_ends() -> TestResult {
    let long = "\u{44f}".repeat(32_000);
    let parts = [
        "FIRST",
        &long,
        &long,
        &long,
        &long,
        "LAST",
        "Attachment: a.txt\nHidden.",
    ];
    let conversation = conversation(&[&["Short."], &parts])?;

    let context = archive_context(&conversation);

    assert!(context.source.chars().count() <= ARCHIVE_CONTEXT_CHARACTERS);
    let (beginning, end) = context
        .source
        .split_once("[a part of the conversation is left out here]\n")
        .ok_or("the context must say that a part is missing")?;
    assert!(beginning.contains("text: FIRST\n"));
    assert!(end.starts_with("message_id: m-2\nrole: assistant\n"));
    assert!(end.contains("text: LAST\n"));
    assert!(!end.contains("Hidden."));
    assert!(end.ends_with("[the rest of the attachments is left out here]\n"));
    assert_eq!(whole(&conversation), [true, false]);
    Ok(())
}

/// A fact can hold so many short messages that their ids alone are above the limit.
#[test]
fn many_empty_messages_stay_below_the_limit() -> TestResult {
    let conversation = conversation(&vec![&[] as &[&str]; 20_000])?;

    let context = archive_context(&conversation);

    assert!(context.source.chars().count() <= ARCHIVE_CONTEXT_CHARACTERS);
    assert!(context.has("m-1") && context.has("m-20000") && !context.has("m-10000"));
    Ok(())
}

/// The entry holds 300000 bytes, cut from the start, so an attachment must not come before a message.
#[tokio::test]
async fn search_and_the_reader_know_what_an_attachment_pushed_out() -> TestResult {
    let database = TestDatabase::create().await?;
    let long = format!("Attachment: book.txt\nquokka {}", "x ".repeat(32_000));
    let conversation = conversation(&[&[long.as_str(); 6], &["The zanzibar plan is final."]])?;
    let provider = ScriptedProvider::new([Ok(ProviderResponse {
        bytes: br#"{"summary":"A plan.","summary_message_ids":["m-2"],"decisions":[]}"#.to_vec(),
        request_id: None,
        usage: ProviderUsage {
            input_tokens: 1,
            output_tokens: 1,
        },
    })]);
    let root = ratatoskr_knowledge::test_support::TemporaryBlobRoot::create().await?;
    let store = BlobStore::new(root.path().to_path_buf(), 8_388_608);

    FamilyPipeline::new(
        &database.database,
        &provider,
        &store,
        Duration::from_secs(5),
    )
    .execute_archive(&conversation)
    .await?;

    let (lead, body): (String, String) =
        sqlx::query_as("select lead, body from knowledge.search_documents")
            .fetch_one(database.database.pool())
            .await?;
    assert_eq!(lead, "The zanzibar plan is final.");
    assert!(body.starts_with("The zanzibar plan is final.\nAttachment: book.txt\nquokka "));
    let blocks: serde_json::Value = sqlx::query_scalar(
        "select jsonb_path_query_array(document, '$.blocks[*].in_context')
         from knowledge.analysis_outputs",
    )
    .fetch_one(database.database.pool())
    .await?;
    assert_eq!(blocks, json!([false, true]));
    let version: String =
        sqlx::query_scalar("select context_builder_version from knowledge.analysis_runs")
            .fetch_one(database.database.pool())
            .await?;
    assert_eq!(version, "archive_context_v1-max-characters-100000");
    database.cleanup().await?;
    Ok(())
}
