//! The exact document that one analysis was made from, as ordered and identified blocks.
//!
//! Each accepted output stores this document in its own row. The owner of a source can hold a later
//! extraction under the same document id, so a reader that asks the owner could get another text.

use ratatoskr_ai_archive_contracts::{AiConversation, AiProject};
use ratatoskr_document_contracts::{Document, LanguageTag};
use ratatoskr_github_contracts::RepositoryAnalysisAttributes;
use ratatoskr_social_contracts::SocialSourceSnapshot;
use serde_json::{Map, Value};

use crate::family_analysis::{message_text, role_name};
use crate::{ArchiveContext, NoteRevision, PreparedContext};

/// The document of one accepted analysis.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AnalyzedDocument {
    /// The title at the time of the analysis, when the source has one.
    pub(crate) title: Option<String>,
    /// The language that the source owner declared.
    pub(crate) language: Option<String>,
    /// The address that the document was extracted from, when it is one of the web.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) source_url: Option<String>,
    /// All blocks in source order, also the ones that did not fit into the model context.
    pub(crate) blocks: Vec<AnalyzedBlock>,
}

/// One block that a citation can name.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct AnalyzedBlock {
    /// The identity of the block, unique inside its document.
    pub(crate) block_id: String,
    /// Whether the model received the block.
    pub(crate) in_context: bool,
    /// The `kind` and the content fields of the block.
    #[serde(flatten)]
    pub(crate) content: Map<String, Value>,
}

impl AnalyzedBlock {
    fn text(block_id: &str, kind: &str, text: &str) -> Self {
        let mut content = Map::new();
        content.insert("kind".to_owned(), kind.into());
        content.insert("text".to_owned(), text.into());
        Self {
            block_id: block_id.to_owned(),
            in_context: true,
            content,
        }
    }

    fn with(mut self, key: &str, value: impl Into<Value>) -> Self {
        self.content.insert(key.to_owned(), value.into());
        self
    }

    /// The text of the block, or nothing for a kind that has no single text.
    pub(crate) fn text_value(&self) -> Option<&str> {
        self.content.get("text").and_then(Value::as_str)
    }
}

impl AnalyzedDocument {
    /// The blocks of the Document IR as the extractor published them.
    pub(crate) fn of_article(
        document: &Document,
        context: &PreparedContext,
    ) -> Result<Self, serde_json::Error> {
        let mut blocks = Vec::with_capacity(document.blocks.len());
        for (index, block) in (0_u32..).zip(&document.blocks) {
            let mut value = serde_json::to_value(block)?;
            if let Some(fields) = value.as_object_mut() {
                fields.insert(
                    "in_context".to_owned(),
                    context.included_block_indexes.contains(&index).into(),
                );
            }
            blocks.push(serde_json::from_value(value)?);
        }
        Ok(Self {
            title: document.title.clone(),
            language: document
                .language
                .as_ref()
                .map(LanguageTag::as_str)
                .map(str::to_owned),
            source_url: web_address(document.source_address.as_str()),
            blocks,
        })
    }

    /// The normalized text of the post; a post without text has no block.
    pub(crate) fn of_social(snapshot: &SocialSourceSnapshot) -> Self {
        Self::whole(
            None,
            snapshot
                .text
                .iter()
                .map(|text| AnalyzedBlock::text("post", "paragraph", text.as_str()))
                .collect(),
        )
    }

    /// One block for each message, also for a message without text, because an analysis can cite it.
    pub(crate) fn of_conversation(conversation: &AiConversation, context: &ArchiveContext) -> Self {
        let blocks = conversation
            .messages
            .iter()
            .zip(context.whole_messages())
            .map(|(message, in_context)| AnalyzedBlock {
                in_context,
                ..AnalyzedBlock::text(
                    message.external_message_id.as_str(),
                    "message",
                    &message_text(message),
                )
                .with("role", role_name(message.author_role))
            })
            .collect();
        let title = conversation
            .title
            .as_ref()
            .map(|title| title.as_str().to_owned());
        Self::whole(title, blocks)
    }

    /// The title, the description and the instructions that the project has.
    pub(crate) fn of_project(project: &AiProject) -> Self {
        let title = project.title.as_str();
        let mut blocks = vec![AnalyzedBlock::text("title", "heading", title).with("level", 1)];
        blocks.extend(
            project
                .description
                .iter()
                .map(|text| AnalyzedBlock::text("description", "paragraph", text.as_str())),
        );
        blocks.extend(
            project
                .instructions
                .iter()
                .map(|text| AnalyzedBlock::text("instructions", "paragraph", text.as_str())),
        );
        Self::whole(Some(title.to_owned()), blocks)
    }

    /// The Markdown of the note revision.
    pub(crate) fn of_note(note: &NoteRevision) -> Self {
        Self::whole(
            Some(note.title()),
            vec![AnalyzedBlock::text("note", "markdown", &note.text)],
        )
    }

    /// The metadata and the README that the request named.
    pub(crate) fn of_repository(
        attributes: &RepositoryAnalysisAttributes,
        readme: Option<&str>,
    ) -> Self {
        let name = attributes.repository_full_name.as_str();
        let mut blocks = vec![AnalyzedBlock::text("full_name", "heading", name).with("level", 1)];
        blocks.extend(
            attributes
                .description
                .iter()
                .map(|text| AnalyzedBlock::text("description", "paragraph", text.as_str())),
        );
        blocks.extend(
            attributes
                .primary_language
                .iter()
                .map(|text| AnalyzedBlock::text("primary_language", "paragraph", text.as_str())),
        );
        blocks.extend(readme.map(|text| AnalyzedBlock::text("readme", "markdown", text)));
        Self::whole(Some(name.to_owned()), blocks)
    }

    fn whole(title: Option<String>, blocks: Vec<AnalyzedBlock>) -> Self {
        Self {
            title,
            language: None,
            source_url: None,
            blocks,
        }
    }
}

/// The address when a browser can open it. The contract keeps the scheme in lowercase.
fn web_address(address: &str) -> Option<String> {
    (address.starts_with("https://") || address.starts_with("http://")).then(|| address.to_owned())
}

#[cfg(test)]
mod tests {
    use super::web_address;

    #[test]
    fn only_a_web_address_is_served() {
        for address in ["https://example.com/a?b=c", "http://example.com/"] {
            assert_eq!(web_address(address).as_deref(), Some(address));
        }
        for address in [
            "document:notes",
            "file:///etc/passwd",
            "javascript:alert(1)",
            "httpsx:a",
        ] {
            assert_eq!(web_address(address), None);
        }
    }
}
