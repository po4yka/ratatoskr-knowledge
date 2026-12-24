//! The plain text of a block that is not a heading or a paragraph, for search and embeddings.

use ratatoskr_document_contracts::DocumentBlock;

/// The text of a list, a code block, a quote or a table, or nothing when it is blank.
///
/// Each list item is one line, indented by two spaces for each level. Each table row is one line,
/// the header first, with ` | ` between its cells. Code keeps its line breaks.
pub(crate) fn structured_text(block: &DocumentBlock) -> Option<String> {
    let text = match block {
        DocumentBlock::List { items, .. } => items
            .iter()
            .map(|item| format!("{}{}", "  ".repeat(usize::from(item.depth)), item.text))
            .collect::<Vec<_>>()
            .join("\n"),
        DocumentBlock::Code { text, .. } | DocumentBlock::Quote { text, .. } => text.clone(),
        DocumentBlock::Table { header, rows, .. } => std::iter::once(header)
            .filter(|header| !header.is_empty())
            .chain(rows)
            .map(|row| row.join(" | "))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => return None,
    };
    (!text.trim().is_empty()).then_some(text)
}
