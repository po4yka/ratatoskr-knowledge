//! One case for each analysis family: the request of the service and the validation of the service.

use ratatoskr_ai_archive_contracts::{AiContentPart, AiConversation, AiProject};
use ratatoskr_document_contracts::{Document, DocumentAddress, DocumentBlock};
use ratatoskr_github_contracts::RepositoryAnalysisRequested;
use ratatoskr_identifiers::{
    BlockId, ContentDigest, DigestAlgorithm, DigestHex, DocumentId, TenantRef, UserId,
};
use ratatoskr_knowledge::{
    ArticleValidationError, ChannelRecapOutputLanguage, ChannelRecapResultError, Config, EvalCase,
    FamilyValidationError, GenerationRequest, NoteRevision, PreparedChannelRecapContext,
    PreparedChannelRecapSource, archive_context, archive_generation_request,
    archive_project_generation_request, build_channel_recap_provider_request,
    build_generation_request, note_generation_request, prepare_context,
    repository_generation_request, score_case, social_generation_request,
    validate_archive_analysis, validate_archive_project_analysis, validate_article_citations,
    validate_article_json, validate_article_texts, validate_channel_recap_model_output,
    validate_note_analysis, validate_repository_analysis, validate_social_analysis,
};
use ratatoskr_social_contracts::SocialSourceSnapshot;
use serde_json::Value;

use super::Outcome;

/// One call of the check.
pub(crate) struct Case {
    pub(crate) id: String,
    pub(crate) request: GenerationRequest,
    /// The text whose language the answer has to have.
    pub(crate) source: String,
    pub(crate) judge: Box<dyn Fn(&Value) -> Judged>,
}

/// What the validation of the family says about one answer.
#[derive(Default)]
pub(crate) struct Judged {
    /// The names of the failed checks.
    pub(crate) failed: Vec<String>,
    /// Which limit an answer broke, without a word of the answer.
    pub(crate) detail: String,
    /// The summary of a valid answer.
    pub(crate) summary: Option<String>,
}

/// A case of the evaluation harness, with its checks and the validation of the article pipeline.
pub(crate) fn article(case: EvalCase, context_characters: usize) -> Outcome<Case> {
    let context = prepare_context(&document(&case)?, context_characters)?;
    let request = build_generation_request(&context)?;
    let id = case.id.clone();
    let source = case.source.blocks.join("\n");
    let schema = request.output_schema.clone();
    let judge = move |value: &Value| {
        let mut judged = Judged {
            detail: broken_limits(&schema, value),
            ..Judged::default()
        };
        for check in score_case(&case, value).checks {
            if !check.passed {
                judged.failed.push(check.name);
            }
        }
        if let Ok(article) = validate_article_json(value) {
            if let Err(ArticleValidationError::Text(fault)) =
                validate_article_texts(&article, &context)
            {
                judged.failed.push(fault.code().to_owned());
            }
            if validate_article_citations(&article, &context).is_err() {
                judged.failed.push("citation".to_owned());
            }
            judged.summary = Some(article.summary);
        }
        judged
    };
    Ok(Case {
        id,
        request,
        source,
        judge: Box::new(judge),
    })
}

/// The invented source of every other family.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Sources {
    repository: Repository,
    social: SocialSourceSnapshot,
    archive_conversation: AiConversation,
    archive_project: AiProject,
    note: Note,
    recap: Vec<Post>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Repository {
    request: RepositoryAnalysisRequested,
    readme: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Note {
    path: String,
    text: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Post {
    channel: String,
    published_at: String,
    content: String,
}

/// One case for each family but the article.
pub(crate) fn others(sources: &[u8], config: &Config) -> Outcome<Vec<Case>> {
    let Sources {
        repository: Repository { request, readme },
        social,
        archive_conversation,
        archive_project,
        note,
        recap,
    } = serde_json::from_slice(sources)?;
    let conversation = archive_context(&archive_conversation);
    let said = archive_conversation
        .messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter_map(|part| match part {
            AiContentPart::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    let note = note_revision(note)?;
    Ok(vec![
        family(
            "repository",
            repository_generation_request(&request, Some(&readme))?,
            readme.clone(),
            move |value| {
                validate_repository_analysis(value, &request, Some(&readme))
                    .map(|analysis| analysis.summary)
                    .map_err(family_check)
            },
        ),
        family(
            "social",
            social_generation_request(&social)?,
            social
                .text
                .as_ref()
                .map_or_default(|text| text.as_str().to_owned()),
            move |value| {
                validate_social_analysis(value, &social)
                    .map(|analysis| analysis.summary)
                    .map_err(family_check)
            },
        ),
        family(
            "archive-conversation",
            archive_generation_request(&conversation)?,
            said,
            move |value| {
                validate_archive_analysis(value, &conversation)
                    .map(|analysis| analysis.summary)
                    .map_err(family_check)
            },
        ),
        family(
            "archive-project",
            archive_project_generation_request(&archive_project)?,
            archive_project.title.as_str().to_owned(),
            move |value| {
                validate_archive_project_analysis(value, &archive_project)
                    .map(|analysis| analysis.summary)
                    .map_err(family_check)
            },
        ),
        family(
            "note",
            note_generation_request(&note)?,
            note.text.clone(),
            move |value| {
                validate_note_analysis(value, &note.text)
                    .map(|analysis| analysis.summary)
                    .map_err(family_check)
            },
        ),
        channel_recap(recap, config.limits.provider_max_output_tokens)?,
    ])
}

fn family(
    id: &str,
    request: GenerationRequest,
    source: String,
    validate: impl Fn(&Value) -> Result<String, &'static str> + 'static,
) -> Case {
    let schema = request.output_schema.clone();
    let judge = move |value: &Value| {
        let (failed, summary) = match validate(value) {
            Ok(summary) => (Vec::new(), Some(summary)),
            Err(check) => (vec![check.to_owned()], None),
        };
        Judged {
            failed,
            detail: broken_limits(&schema, value),
            summary,
        }
    };
    Case {
        id: id.to_owned(),
        request,
        source,
        judge: Box::new(judge),
    }
}

const fn family_check(error: FamilyValidationError) -> &'static str {
    match error {
        FamilyValidationError::Structural => "structural",
        FamilyValidationError::Decode => "decode",
        FamilyValidationError::Citation => "citation",
        FamilyValidationError::Excerpt => "excerpt",
        FamilyValidationError::Evidence => "evidence",
        FamilyValidationError::Text(fault) => fault.code(),
        _ => "schema",
    }
}

/// The places in the schema that the answer broke. They hold names of the contract only.
fn broken_limits(schema: &Value, value: &Value) -> String {
    let Ok(validator) = jsonschema::validator_for(schema) else {
        return " broken=schema".to_owned();
    };
    let places: Vec<String> = validator
        .iter_errors(value)
        .map(|error| error.schema_path().to_string())
        .collect();
    if places.is_empty() {
        String::new()
    } else {
        format!(" broken={}", places.join(","))
    }
}

fn note_revision(note: Note) -> Outcome<NoteRevision> {
    Ok(NoteRevision {
        tenant: TenantRef::of_user(UserId::new_v7()),
        file_id: uuid::Uuid::now_v7(),
        path: note.path,
        blob: serde_json::from_value(serde_json::json!({
            "owner_service": "ratatoskr-notes",
            "digest": {"algorithm": "sha256", "hex": "0".repeat(64)},
            "media_type": "text/markdown",
            "length_bytes": note.text.len(),
        }))?,
        text: note.text,
    })
}

fn channel_recap(posts: Vec<Post>, max_output_tokens: u32) -> Outcome<Case> {
    let count = posts.len();
    let source = posts.iter().map(|post| post.content.as_str()).collect();
    let sources: Vec<PreparedChannelRecapSource> = (0..)
        .zip(posts)
        .map(|(index, post): (u32, Post)| PreparedChannelRecapSource {
            revision_ref: format!("channel-post-revision:018f0000-0000-7000-8000-{index:012}"),
            channel_ref: format!(
                "telegram-public-channel:018f0000-0000-7000-8000-{:012}",
                100 + index
            ),
            channel_label: post.channel,
            published_at: post.published_at,
            content_digest_hex: "0".repeat(64),
            content: post.content,
            content_truncated: false,
        })
        .collect();
    let context = PreparedChannelRecapContext {
        version: "live-model-check",
        sources,
        omissions: Vec::new(),
        selected_count: count,
        included_count: count,
        omitted_count: 0,
        channel_count: count,
        used_characters: 0,
        estimated_tokens: 0,
        context_digest_hex: "0".repeat(64),
    };
    let language = ChannelRecapOutputLanguage::Ru;
    let request = build_channel_recap_provider_request(&context, language, max_output_tokens)?
        .into_generation_request()?;
    Ok(family("channel-recap", request, source, move |value| {
        validate_channel_recap_model_output(value, &context, &"0".repeat(64), language)
            .map(|recap| recap.overview)
            .map_err(recap_check)
    }))
}

const fn recap_check(error: ChannelRecapResultError) -> &'static str {
    match error {
        ChannelRecapResultError::Structural => "structural",
        ChannelRecapResultError::Decode => "decode",
        ChannelRecapResultError::Citation => "citation",
        ChannelRecapResultError::ForbiddenLink => "forbidden_link",
        ChannelRecapResultError::Linkage => "linkage",
        ChannelRecapResultError::Text(fault) => fault.code(),
        _ => "schema",
    }
}

fn document(case: &EvalCase) -> Outcome<Document> {
    Ok(Document {
        document_id: DocumentId::new_v7(),
        source_address: DocumentAddress::parse("document:live-model-check")?,
        content_digest: ContentDigest {
            algorithm: DigestAlgorithm::Sha256,
            hex: DigestHex::parse(&"0".repeat(64))?,
        },
        title: Some(case.source.title.clone()),
        language: None,
        blocks: case
            .source
            .blocks
            .iter()
            .map(|text| DocumentBlock::Paragraph {
                block_id: BlockId::new_v7(),
                text: text.clone(),
            })
            .collect(),
        provenance: Vec::new(),
    })
}
