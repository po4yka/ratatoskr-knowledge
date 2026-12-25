//! What every prompt says about the quoted passage and the language, and what a repair says about the
//! rule that the first answer broke.

use std::time::Duration;

use ratatoskr_ai_archive_contracts::{AiConversation, AiProject};
use ratatoskr_github_contracts::RepositoryAnalysisRequested;
use ratatoskr_identifiers::{BlobRef, EntityRef, TenantRef};
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    BlobStore, EventCause, FamilyPipeline, GenerationRequest, NoteRevision, PreparedContext,
    ProviderResponse, ProviderUsage, RepositoryReadmeError, RepositoryReadmeResolver,
    ScriptedProvider, archive_context, archive_generation_request,
    archive_project_generation_request, build_generation_request, note_generation_request,
    repository_generation_request, social_generation_request,
};
use ratatoskr_social_contracts::SocialSourceSnapshot;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

type Outcome<T = ()> = Result<T, Box<dyn std::error::Error>>;

const LANGUAGE_RULE: &str = include_str!("../../../prompts/shared/output-language.txt");
const EXCERPT_RULE: &str = include_str!("../../../prompts/shared/evidence-excerpt.txt");

/// The invented source of each family.
struct Sources {
    repository: RepositoryAnalysisRequested,
    social: SocialSourceSnapshot,
    conversation: AiConversation,
    project: AiProject,
    note: NoteRevision,
}

fn sources() -> Outcome<Sources> {
    let mut all: Value =
        serde_json::from_str(include_str!("../fixtures/live_check/families.json"))?;
    let mut take = |path: &str| all.pointer_mut(path).map(Value::take).ok_or("no source");
    let text: String = serde_json::from_value(take("/note/text")?)?;
    Ok(Sources {
        repository: serde_json::from_value(take("/repository/request")?)?,
        social: serde_json::from_value(take("/social")?)?,
        conversation: serde_json::from_value(take("/archive_conversation")?)?,
        project: serde_json::from_value(take("/archive_project")?)?,
        note: NoteRevision {
            tenant: TenantRef::parse("user:018f0000-0000-7000-8000-000000000005")?,
            file_id: uuid::Uuid::now_v7(),
            path: "Garden.md".to_owned(),
            blob: serde_json::from_value(json!({
                "owner_service": "ratatoskr-notes",
                "digest": {"algorithm": "sha256", "hex": hex::encode(Sha256::digest(&text))},
                "media_type": "text/markdown",
                "length_bytes": text.len(),
            }))?,
            text,
        },
    })
}

/// The channel recap is not here, because its command names the language.
#[test]
fn every_family_shares_the_rules_of_the_language_and_the_passage() -> Outcome {
    let sources = sources()?;
    let article = PreparedContext {
        source: String::new(),
        included_block_indexes: vec![0],
        omitted_block_indexes: Vec::new(),
        character_budget: 1,
        truncated: false,
    };
    let requests: [GenerationRequest; 6] = [
        build_generation_request(&article)?,
        archive_generation_request(&archive_context(&sources.conversation))?,
        repository_generation_request(&sources.repository, None)?,
        social_generation_request(&sources.social)?,
        archive_project_generation_request(&sources.project)?,
        note_generation_request(&sources.note)?,
    ];
    for request in &requests {
        let name = &request.prompt_version;
        let task = &request.task_instruction;
        assert!(task.contains(LANGUAGE_RULE.trim()), "{name}: {task}");
        let quotes = request
            .output_schema
            .pointer("/properties/evidence_excerpt")
            .is_some();
        assert_eq!(task.contains(EXCERPT_RULE.trim()), quotes, "{name}: {task}");
    }
    for word in ["main language", "names", "code", "quotes"] {
        assert!(LANGUAGE_RULE.contains(word), "{word}");
    }
    for word in [
        "evidence_excerpt",
        "continuous",
        "one sentence",
        "ellipsis",
        "description",
    ] {
        assert!(EXCERPT_RULE.contains(word), "{word}");
    }
    let [_, archive, ..] = &requests;
    assert!(archive.task_instruction.contains("message_id: "));
    Ok(())
}

struct NoReadme;

impl RepositoryReadmeResolver for NoReadme {
    fn read_readme<'a>(
        &'a self,
        _reference: &'a BlobRef,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<u8>, RepositoryReadmeError>> + Send + 'a>,
    > {
        Box::pin(async { Ok(Vec::new()) })
    }
}

fn answer(value: &Value) -> ProviderResponse {
    ProviderResponse {
        bytes: value.to_string().into_bytes(),
        request_id: Some("scripted".to_owned()),
        usage: ProviderUsage {
            input_tokens: 5,
            output_tokens: 5,
        },
    }
}

/// The second call is paid too and does not see the first answer, so it gets the broken rule itself.
#[tokio::test]
async fn a_repair_names_the_rule_that_the_answer_broke() -> Outcome {
    let quote = |excerpt: &str| json!({"summary": "s", "topics": [], "evidence_excerpt": excerpt});
    let with = |mut value: Value, name: &str, field: &str| {
        if let Some(fields) = value.as_object_mut() {
            fields.insert(name.to_owned(), json!(field));
        }
        value
    };
    let cites = |id: &str| json!({"summary": "s", "summary_message_ids": [id], "decisions": []});
    let passage = "Капельная лента экономит воду";
    for (family, bad, good, code, rule) in [
        (
            "note",
            quote("Капельная лента ... Огурцы поливать утром"),
            quote(passage),
            "excerpt",
            "continuous passage",
        ),
        (
            "note",
            with(quote(passage), "LEAKME", "x"),
            quote(passage),
            "schema",
            "no other property",
        ),
        (
            "social",
            with(quote("text: Перевёл сборку"), "confidence", "grounded"),
            with(quote("Перевёл сборку"), "confidence", "grounded"),
            "excerpt",
            "continuous passage",
        ),
        (
            "conversation",
            cites("LEAKME"),
            cites("msg-0003"),
            "message_id",
            "message_id: ",
        ),
        (
            "repository",
            with(quote("example/tide-table"), "readme_evidence", "present"),
            with(quote("example/tide-table"), "readme_evidence", "absent"),
            "evidence",
            "readme_evidence",
        ),
    ] {
        let sources = sources()?;
        let database = TestDatabase::create().await?;
        let root = TemporaryBlobRoot::create().await?;
        let blobs = BlobStore::new(root.path(), 65_536);
        let provider = ScriptedProvider::new([Ok(answer(&bad)), Ok(answer(&good))]);
        let limit = Duration::from_secs(5);
        let pipeline = FamilyPipeline::new(&database.database, &provider, &blobs, limit);
        match family {
            "note" => drop(pipeline.execute_note(&sources.note).await?),
            "social" => drop(pipeline.execute_social(&sources.social).await?),
            "conversation" => drop(pipeline.execute_archive(&sources.conversation).await?),
            _ => {
                let cause = EventCause {
                    event_id: uuid::Uuid::now_v7(),
                    correlation_id: EntityRef::parse(
                        "operation:018f0000-0000-7000-8000-000000000902",
                    )?,
                };
                let run = pipeline.execute_repository(&sources.repository, &cause, &NoReadme);
                drop(run.await?);
            }
        }

        let stored: Option<String> = sqlx::query_scalar(
            "select validation_code from knowledge.analysis_attempts where ordinal = 1",
        )
        .fetch_one(database.database.pool())
        .await?;
        assert_eq!(stored.as_deref(), Some(code), "{family}");
        let requests = provider.requests()?;
        let [first, second] = requests.as_slice() else {
            return Err(format!("{family}: {} calls", requests.len()).into());
        };
        let repair = second
            .task_instruction
            .strip_prefix(&first.task_instruction)
            .ok_or("the repair follows the task")?;
        assert!(
            repair.contains(&format!("Repair validation code: {code}.")),
            "{repair}"
        );
        assert!(repair.contains(rule), "{family}: {repair}");
        assert!(
            !repair.contains("LEAKME"),
            "nothing of the answer: {repair}"
        );
        database.cleanup().await?;
    }
    Ok(())
}
