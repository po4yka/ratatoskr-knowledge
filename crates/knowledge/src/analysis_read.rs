//! Tenant-scoped reads of one accepted analysis and of the exact document it was made from.

use ratatoskr_identifiers::WireTimestamp;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::Row as _;
use uuid::Uuid;

use crate::analyzed_document::{AnalyzedBlock, AnalyzedDocument};
use crate::family_analysis::validate_schema;
use crate::stored_time::wire_time;
use crate::{
    AnalysisTag, ArchiveAnalysis, ArchiveProjectAnalysis, ArticleAnalysis, Database, NoteAnalysis,
    ReadState, RepositoryAnalysis, SocialAnalysis, archive_analysis_schema,
    archive_project_analysis_schema, article_analysis_schema, note_analysis_schema,
    repository_analysis_schema, social_analysis_schema,
};

/// The largest serialized page of a document, in bytes.
pub const DOCUMENT_PAGE_BYTES: usize = 262_144;

/// The longest text of one entry of a page, in bytes. JSON can need six bytes for one byte of text,
/// so an entry of this length always fits into a page.
const ENTRY_TEXT_BYTES: usize = 32_768;

/// Why an analysis or its document could not be read. No variant holds content.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum AnalysisReadError {
    /// The tenant has no accepted analysis with this identity.
    #[error("the analysis does not exist")]
    NotFound,
    /// The source has no analysis yet, and one waits for a budget or an operator.
    #[error("the analysis waits")]
    Waits,
    /// The user removed the source from the library, and it stays out.
    #[error("the source was removed from the library")]
    Removed,
    /// The stored analysis breaks its own contract.
    #[error("the stored analysis breaks its contract")]
    Integrity,
    /// The database failed.
    #[error("the analysis could not be read")]
    Persistence(#[source] sqlx::Error),
}

/// One accepted analysis with its provenance and resolved citations.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AnalysisView {
    /// The identity that search returns for this analysis.
    pub analysis_id: Uuid,
    /// The analysis family, which selects the shape of `result`.
    pub family: &'static str,
    /// The version of the result contract.
    pub contract_version: String,
    /// The version of the prompt.
    pub prompt_version: String,
    /// The version of the context builder.
    pub context_builder_version: String,
    /// The provider of the accepted answer.
    pub provider: String,
    /// The model of the accepted answer.
    pub model: String,
    /// The service that owns the source.
    pub owner_context: String,
    /// The document that was analyzed.
    pub document_id: String,
    /// The title of that document at the time of the analysis.
    pub title: Option<String>,
    /// The web address of the document, when it has one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    /// When the analysis was accepted, in UTC.
    pub analyzed_at: WireTimestamp,
    /// The validated result of the family.
    pub result: Value,
    /// Every citation of the result, in result order.
    pub citations: Vec<Citation>,
    /// The tags of the owner on this analysis, by name.
    pub tags: Vec<AnalysisTag>,
    /// The read state of the owner.
    pub read_state: ReadState,
    /// Whether the owner marked the analysis as a favorite.
    pub favorite: bool,
    /// The analysis that search shows for the source, when it is another one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub newer_analysis_id: Option<Uuid>,
}

/// One statement of the result and one block that supports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Citation {
    /// JSON Pointer (RFC 6901) into `result`.
    pub path: String,
    /// A `block_id` of the document of this analysis.
    pub block_id: String,
}

/// One bounded page of the document of an analysis.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DocumentPage {
    /// The analysis that this document belongs to.
    pub analysis_id: Uuid,
    /// The document that was analyzed.
    pub document_id: String,
    /// The title of the document at the time of the analysis.
    pub title: Option<String>,
    /// The language that the source owner declared.
    pub language: Option<String>,
    /// The entries of this page in document order.
    pub blocks: Vec<DocumentEntry>,
    /// The offset of the next page, or nothing on the last page.
    pub next_offset: Option<usize>,
}

/// One block, or one part of a block whose text is too long for one entry.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DocumentEntry {
    #[serde(flatten)]
    block: AnalyzedBlock,
    /// Whether the next entry holds more text of the same block.
    continues: bool,
}

/// Reads the accepted analysis `analysis_id` of `tenant_ref`.
///
/// # Errors
///
/// Returns [`AnalysisReadError::NotFound`] for an unknown identity and for the identity of another
/// tenant, [`AnalysisReadError::Integrity`] when the stored result breaks its contract or cites a
/// block that its document does not have, and [`AnalysisReadError::Persistence`] for a database
/// failure.
pub async fn read_analysis(
    database: &Database,
    tenant_ref: &str,
    analysis_id: Uuid,
) -> Result<AnalysisView, AnalysisReadError> {
    let row = sqlx::query(
        "select r.contract_version, r.prompt_version, r.context_builder_version,
                a.provider, a.model, s.owner_context, s.source_document_id,
                (extract(epoch from o.created_at) * 1000000)::bigint as analyzed_at,
                o.result, o.document,
                coalesce(u.read_state = 'read', false) as is_read,
                coalesce(u.favorite, false) as favorite,
                (select coalesce(jsonb_agg(
                            jsonb_build_object('tag_id', t.tag_id, 'name', t.display_name)
                            order by t.normalized_name, t.tag_id), '[]'::jsonb)
                 from knowledge.analysis_taggings g
                 join knowledge.tags t on t.tag_id = g.tag_id and t.tenant_ref = g.tenant_ref
                 where g.output_id = o.output_id and g.tenant_ref = s.tenant_ref) as tags,
                (select d.latest_output_id from knowledge.search_documents d
                 where d.tenant_ref = s.tenant_ref and d.owner_context = s.owner_context
                   and d.document_id::text = s.source_document_id
                   and d.latest_output_id <> o.output_id
                 order by d.updated_at desc limit 1) as newer_analysis_id
         from knowledge.analysis_outputs o
         join knowledge.analysis_runs r on r.run_id = o.run_id
         join knowledge.source_refs s on s.source_ref_id = r.source_ref_id
         left join lateral (
             select provider, model from knowledge.analysis_attempts
             where run_id = o.run_id and outcome = 'accepted'
             order by ordinal desc limit 1
         ) a on true
         left join knowledge.analysis_user_states u
           on u.output_id = o.output_id and u.tenant_ref = s.tenant_ref
         where o.output_id = $1 and o.accepted and s.tenant_ref = $2",
    )
    .bind(analysis_id)
    .bind(tenant_ref)
    .fetch_optional(database.pool())
    .await
    .map_err(AnalysisReadError::Persistence)?;
    let row = row.ok_or(AnalysisReadError::NotFound)?;
    let text = |column: &str| -> Result<String, AnalysisReadError> {
        row.try_get::<Option<String>, _>(column)
            .map_err(AnalysisReadError::Persistence)?
            .ok_or(AnalysisReadError::Integrity)
    };
    let json = |column: &str| -> Result<Value, AnalysisReadError> {
        row.try_get(column).map_err(AnalysisReadError::Persistence)
    };
    let flag = |column: &str| -> Result<bool, AnalysisReadError> {
        row.try_get(column).map_err(AnalysisReadError::Persistence)
    };
    let read_state = if flag("is_read")? {
        ReadState::Read
    } else {
        ReadState::Unread
    };
    let favorite = flag("favorite")?;
    let tags = serde_json::from_value(json("tags")?).map_err(|_| AnalysisReadError::Integrity)?;
    let analyzed_at = row
        .try_get("analyzed_at")
        .map_err(AnalysisReadError::Persistence)?;
    let analyzed_at = wire_time(analyzed_at).ok_or(AnalysisReadError::Integrity)?;
    let contract_version = text("contract_version")?;
    let result = json("result")?;
    let document = decode_document(json("document")?)?;
    let (family, citations) = resolve(&contract_version, &result, &document)?;
    Ok(AnalysisView {
        analysis_id,
        family,
        contract_version,
        prompt_version: text("prompt_version")?,
        context_builder_version: text("context_builder_version")?,
        provider: text("provider")?,
        model: text("model")?,
        owner_context: text("owner_context")?,
        document_id: text("source_document_id")?,
        title: document.title,
        source_url: document.source_url,
        analyzed_at,
        result,
        citations,
        tags,
        read_state,
        favorite,
        newer_analysis_id: row
            .try_get("newer_analysis_id")
            .map_err(AnalysisReadError::Persistence)?,
    })
}

/// Reads one page of the document that the analysis `analysis_id` of `tenant_ref` was made from.
///
/// A page starts at the entry `offset` and holds at most [`DOCUMENT_PAGE_BYTES`] bytes of JSON.
///
/// # Errors
///
/// Returns the errors of [`read_analysis`].
pub async fn read_analysis_document(
    database: &Database,
    tenant_ref: &str,
    analysis_id: Uuid,
    offset: usize,
) -> Result<DocumentPage, AnalysisReadError> {
    let row: Option<(String, Value)> = sqlx::query_as(
        "select s.source_document_id, o.document
         from knowledge.analysis_outputs o
         join knowledge.analysis_runs r on r.run_id = o.run_id
         join knowledge.source_refs s on s.source_ref_id = r.source_ref_id
         where o.output_id = $1 and o.accepted and s.tenant_ref = $2",
    )
    .bind(analysis_id)
    .bind(tenant_ref)
    .fetch_optional(database.pool())
    .await
    .map_err(AnalysisReadError::Persistence)?;
    let (document_id, document) = row.ok_or(AnalysisReadError::NotFound)?;
    let document = decode_document(document)?;
    let page = DocumentPage {
        analysis_id,
        document_id,
        title: document.title,
        language: document.language,
        blocks: Vec::new(),
        // The longest number that the field can hold, so that the envelope is never larger.
        next_offset: Some(usize::MAX),
    };
    fill_page(page, document.blocks, offset)
}

fn decode_document(document: Value) -> Result<AnalyzedDocument, AnalysisReadError> {
    serde_json::from_value(document).map_err(|_| AnalysisReadError::Integrity)
}

fn fill_page(
    mut page: DocumentPage,
    blocks: Vec<AnalyzedBlock>,
    offset: usize,
) -> Result<DocumentPage, AnalysisReadError> {
    let mut size = json_bytes(&page)?;
    page.next_offset = None;
    let entries = blocks.into_iter().flat_map(split_block).enumerate();
    for (index, entry) in entries.skip(offset) {
        size += json_bytes(&entry)? + 1;
        if size > DOCUMENT_PAGE_BYTES {
            if page.blocks.is_empty() {
                return Err(AnalysisReadError::Integrity);
            }
            page.next_offset = Some(index);
            break;
        }
        page.blocks.push(entry);
    }
    Ok(page)
}

fn json_bytes(value: &impl Serialize) -> Result<usize, AnalysisReadError> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| AnalysisReadError::Integrity)
}

/// Splits a long block. The texts, the items or the rows of the parts together are the exact block,
/// and every part has all other fields.
fn split_block(block: AnalyzedBlock) -> Vec<DocumentEntry> {
    let (field, parts) = if let Some(text) = block.text_value() {
        ("text", split_text(text))
    } else if let Some(items) = block.content.get("items").and_then(Value::as_array) {
        ("items", split_values(items))
    } else if let Some(rows) = block.content.get("rows").and_then(Value::as_array) {
        ("rows", split_values(rows))
    } else {
        ("", Vec::new())
    };
    if parts.len() < 2 {
        return vec![DocumentEntry {
            block,
            continues: false,
        }];
    }
    let last = parts.len() - 1;
    parts
        .into_iter()
        .enumerate()
        .map(|(index, part)| {
            let mut block = block.clone();
            block.content.insert(field.to_owned(), part);
            DocumentEntry {
                block,
                continues: index < last,
            }
        })
        .collect()
}

/// Cuts a text at character boundaries into parts of at most [`ENTRY_TEXT_BYTES`].
fn split_text(text: &str) -> Vec<Value> {
    let mut parts = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        let (part, tail) = rest.split_at(rest.floor_char_boundary(ENTRY_TEXT_BYTES));
        parts.push(part.into());
        rest = tail;
    }
    parts
}

/// Groups list items or table rows into parts of at most [`ENTRY_TEXT_BYTES`] of JSON. An item or a
/// row is never cut: a larger one is a part of its own.
fn split_values(values: &[Value]) -> Vec<Value> {
    let mut parts = Vec::new();
    let mut part = Vec::new();
    let mut size = 0;
    for value in values {
        let bytes = value.to_string().len() + 1;
        if size + bytes > ENTRY_TEXT_BYTES && !part.is_empty() {
            parts.push(Value::Array(std::mem::take(&mut part)));
            size = 0;
        }
        size += bytes;
        part.push(value.clone());
    }
    if !part.is_empty() {
        parts.push(Value::Array(part));
    }
    parts
}

/// Validates the stored result against the contract of its family and resolves its citations.
fn resolve(
    contract_version: &str,
    result: &Value,
    document: &AnalyzedDocument,
) -> Result<(&'static str, Vec<Citation>), AnalysisReadError> {
    match contract_version {
        "article_v1" => {
            let analysis: ArticleAnalysis = decode(result, article_analysis_schema().ok())?;
            Ok(("article", article_citations(&analysis, document)?))
        }
        "repository_analysis_v1" => {
            let analysis: RepositoryAnalysis = decode(result, repository_analysis_schema().ok())?;
            excerpt_citation("repository", &analysis.evidence_excerpt, document)
        }
        "social_analysis_v1" => {
            let analysis: SocialAnalysis = decode(result, social_analysis_schema().ok())?;
            excerpt_citation("social", &analysis.evidence_excerpt, document)
        }
        "archive_project_analysis_v1" => {
            let analysis: ArchiveProjectAnalysis =
                decode(result, archive_project_analysis_schema().ok())?;
            excerpt_citation("ai_archive_project", &analysis.evidence_excerpt, document)
        }
        "note_analysis_v1" => {
            let analysis: NoteAnalysis = decode(result, note_analysis_schema().ok())?;
            excerpt_citation("note", &analysis.evidence_excerpt, document)
        }
        "archive_analysis_v1" => {
            let analysis: ArchiveAnalysis = decode(result, archive_analysis_schema().ok())?;
            Ok((
                "ai_archive_conversation",
                conversation_citations(&analysis, document)?,
            ))
        }
        _ => Err(AnalysisReadError::Integrity),
    }
}

fn decode<T: DeserializeOwned>(
    result: &Value,
    schema: Option<Value>,
) -> Result<T, AnalysisReadError> {
    let schema = schema.ok_or(AnalysisReadError::Integrity)?;
    validate_schema(result, &schema).map_err(|_| AnalysisReadError::Integrity)?;
    serde_json::from_value(result.clone()).map_err(|_| AnalysisReadError::Integrity)
}

fn article_citations(
    analysis: &ArticleAnalysis,
    document: &AnalyzedDocument,
) -> Result<Vec<Citation>, AnalysisReadError> {
    let mut citations = Vec::new();
    for (position, point) in analysis.key_points.iter().enumerate() {
        for &index in &point.source_block_indexes {
            let block = usize::try_from(index)
                .ok()
                .and_then(|index| document.blocks.get(index))
                .filter(|block| block.in_context)
                .ok_or(AnalysisReadError::Integrity)?;
            citations.push(Citation {
                path: format!("/key_points/{position}"),
                block_id: block.block_id.clone(),
            });
        }
    }
    Ok(citations)
}

fn conversation_citations(
    analysis: &ArchiveAnalysis,
    document: &AnalyzedDocument,
) -> Result<Vec<Citation>, AnalysisReadError> {
    let summary = analysis
        .summary_message_ids
        .iter()
        .map(|id| ("/summary".to_owned(), id));
    let decisions = analysis
        .decisions
        .iter()
        .enumerate()
        .map(|(position, decision)| (format!("/decisions/{position}"), &decision.message_id));
    summary
        .chain(decisions)
        .map(|(path, id)| {
            if document.blocks.iter().any(|block| block.block_id == *id) {
                Ok(Citation {
                    path,
                    block_id: id.clone(),
                })
            } else {
                Err(AnalysisReadError::Integrity)
            }
        })
        .collect()
}

/// The first block that holds the excerpt supports it.
fn excerpt_citation(
    family: &'static str,
    excerpt: &str,
    document: &AnalyzedDocument,
) -> Result<(&'static str, Vec<Citation>), AnalysisReadError> {
    let block = document
        .blocks
        .iter()
        .find(|block| {
            block
                .text_value()
                .is_some_and(|text| text.contains(excerpt))
        })
        .ok_or(AnalysisReadError::Integrity)?;
    let citation = Citation {
        path: "/evidence_excerpt".to_owned(),
        block_id: block.block_id.clone(),
    };
    Ok((family, vec![citation]))
}
