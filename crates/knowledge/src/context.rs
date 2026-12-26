use ratatoskr_document_contracts::{Document, DocumentBlock};
use serde::Serialize;

use crate::{AnalysisWork, ArticleValidationError, article_analysis_schema};

const PROMPT_VERSION: &str = "article_prompt_v1";
const SYSTEM_POLICY: &str = include_str!("../../../prompts/article-analysis.v1/system.txt");
const TASK_INSTRUCTION: &str = include_str!("../../../prompts/article-analysis.v1/task.txt");

/// Deterministic source context supplied to one provider call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedContext {
    /// Version-one normalized source rendering.
    pub source: String,
    /// Block indexes included in provider-visible order.
    pub included_block_indexes: Vec<u32>,
    /// Indexes of the blocks omitted from provider input. A block is never cut.
    pub omitted_block_indexes: Vec<u32>,
    /// Configured Unicode character budget.
    pub character_budget: usize,
    /// Whether any block was omitted.
    pub truncated: bool,
}

impl PreparedContext {
    /// The text of the included blocks, without the code and the names of the rendering.
    pub(crate) fn prose(&self) -> String {
        let mut prose = String::new();
        for line in self.source.lines() {
            let block = line
                .strip_prefix("block ")
                .and_then(|line| line.split_once(' '));
            if let Some((_, block)) = block.filter(|(_, block)| !block.starts_with("code")) {
                let (_, text) = block.split_once(": ").unwrap_or_default();
                prose.extend([text, "\n"]);
            }
        }
        prose
    }
}

/// Provider-neutral bounded request with separated trust domains.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GenerationRequest {
    /// Stable prompt identity.
    pub prompt_version: String,
    /// Fixed policy that source content cannot change.
    pub system_policy: String,
    /// Fixed article-analysis task.
    pub task_instruction: String,
    /// Generated strict result schema.
    pub output_schema: serde_json::Value,
    /// Untrusted provider-visible source evidence.
    pub source_content: String,
    /// Which spend limit pays for the call. The provider never sees it.
    #[serde(skip)]
    pub work: AnalysisWork,
}

/// Deterministic context preparation failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ContextError {
    /// The finite budget cannot hold required document identity fields.
    #[error("the context character budget is too small")]
    BudgetTooSmall,
    /// The document has no block, so there is nothing to analyse.
    #[error("the document has no content")]
    Empty,
    /// No block of the document fits the budget. An analysis has to cite a block of its context, so
    /// no answer of a provider could be valid.
    #[error("no block of the document fits the context character budget")]
    NoBlockFits,
    /// The document has more blocks than the shared index type can address.
    #[error("the document has too many blocks")]
    TooManyBlocks,
    /// A Document IR string could not be encoded deterministically.
    #[error("the document context could not be encoded")]
    Encode,
}

/// Builds a provider-neutral request from prepared source context.
///
/// # Errors
///
/// Returns [`ArticleValidationError`] when the generated output schema cannot be built.
pub fn build_generation_request(
    context: &PreparedContext,
) -> Result<GenerationRequest, ArticleValidationError> {
    Ok(GenerationRequest {
        prompt_version: PROMPT_VERSION.to_owned(),
        system_policy: SYSTEM_POLICY.to_owned(),
        task_instruction: crate::prompt_rules::task(TASK_INSTRUCTION),
        output_schema: article_analysis_schema()?,
        source_content: context.source.clone(),
        work: crate::AnalysisWork::New,
    })
}

/// Prepares version-one provider-visible source context.
///
/// # Errors
///
/// Returns [`ContextError`] when the budget cannot hold the required metadata or not one block.
pub fn prepare_context(
    document: &Document,
    character_budget: usize,
) -> Result<PreparedContext, ContextError> {
    if document.blocks.is_empty() {
        return Err(ContextError::Empty);
    }
    let title = serde_json::to_string(&document.title).map_err(|_| ContextError::Encode)?;
    let language = serde_json::to_string(
        &document
            .language
            .as_ref()
            .map(ratatoskr_document_contracts::LanguageTag::as_str),
    )
    .map_err(|_| ContextError::Encode)?;
    let mut source = format!("title: {title}\nlanguage: {language}\n");
    if source.chars().count() > character_budget {
        return Err(ContextError::BudgetTooSmall);
    }

    let mut included_block_indexes = Vec::new();
    let mut omitted_block_indexes = Vec::new();
    let mut ended = false;
    for (position, block) in document.blocks.iter().enumerate() {
        let index = u32::try_from(position).map_err(|_| ContextError::TooManyBlocks)?;
        let Some(rendered) = render_block(index, block)? else {
            ended = true;
            omitted_block_indexes.push(index);
            continue;
        };
        let fits = source.chars().count() + rendered.chars().count() <= character_budget;
        if ended || !fits {
            // A long list, code block or table leaves the prose after it its place.
            ended |= !matches!(
                block,
                DocumentBlock::List { .. }
                    | DocumentBlock::Code { .. }
                    | DocumentBlock::Table { .. }
            );
            omitted_block_indexes.push(index);
        } else {
            source.push_str(&rendered);
            included_block_indexes.push(index);
        }
    }

    if included_block_indexes.is_empty() {
        return Err(ContextError::NoBlockFits);
    }
    let truncated = !omitted_block_indexes.is_empty();
    Ok(PreparedContext {
        source,
        included_block_indexes,
        omitted_block_indexes,
        character_budget,
        truncated,
    })
}

/// Renders one block as one line. Every string of the source is JSON, so none can forge a line.
fn render_block(index: u32, block: &DocumentBlock) -> Result<Option<String>, ContextError> {
    let (label, content) = match block {
        DocumentBlock::Heading { level, text, .. } => (format!("heading {level}"), json(text)?),
        DocumentBlock::Paragraph { text, .. } => ("paragraph".to_owned(), json(text)?),
        DocumentBlock::List { ordered, items, .. } => {
            let order = if *ordered { "ordered" } else { "unordered" };
            let items: Vec<_> = items.iter().map(|item| (item.depth, &item.text)).collect();
            (format!("{order} list of [depth, text]"), json(&items)?)
        }
        DocumentBlock::Code { language, text, .. } => {
            let label = match language {
                Some(language) => format!("code in {}", json(language)?),
                None => "code".to_owned(),
            };
            (label, json(text)?)
        }
        DocumentBlock::Quote { text, .. } => ("quote".to_owned(), json(text)?),
        DocumentBlock::Table { header, rows, .. } => {
            let label = if header.is_empty() {
                "table".to_owned()
            } else {
                format!("table with header {}", json(header)?)
            };
            (label, json(rows)?)
        }
        _ => return Ok(None),
    };
    Ok(Some(format!("block {index} {label}: {content}\n")))
}

fn json<T: Serialize + ?Sized>(value: &T) -> Result<String, ContextError> {
    serde_json::to_string(value).map_err(|_| ContextError::Encode)
}
