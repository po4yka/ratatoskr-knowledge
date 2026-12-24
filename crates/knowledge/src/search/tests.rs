//! The text that a Document gives to the search.

use ratatoskr_document_contracts::{Document, DocumentAddress, DocumentBlock};
use ratatoskr_identifiers::{BlockId, ContentDigest, DigestAlgorithm, DigestHex, DocumentId};

use super::{SearchText, extract_search_text};

fn fixture_document(
    title: Option<&str>,
    blocks: Vec<DocumentBlock>,
) -> Result<Document, Box<dyn std::error::Error>> {
    Ok(Document {
        document_id: DocumentId::new_v7(),
        source_address: DocumentAddress::parse("document:search-extract")?,
        content_digest: ContentDigest {
            algorithm: DigestAlgorithm::Sha256,
            hex: DigestHex::parse(&"a".repeat(64))?,
        },
        title: title.map(str::to_owned),
        language: None,
        blocks,
        provenance: Vec::new(),
    })
}

fn heading(text: &str) -> DocumentBlock {
    DocumentBlock::Heading {
        block_id: BlockId::new_v7(),
        level: 1,
        text: text.to_owned(),
    }
}

fn paragraph(text: &str) -> DocumentBlock {
    DocumentBlock::Paragraph {
        block_id: BlockId::new_v7(),
        text: text.to_owned(),
    }
}

#[test]
fn title_comes_from_the_document_title_field() -> Result<(), Box<dyn std::error::Error>> {
    let document = fixture_document(
        Some("Doc Title"),
        vec![
            heading("First Heading"),
            paragraph("Lead."),
            paragraph("Rest."),
        ],
    )?;

    let text = extract_search_text(&document);

    assert_eq!(
        text,
        SearchText {
            title: "Doc Title".to_owned(),
            lead: "Lead.".to_owned(),
            body: "Rest.".to_owned(),
        }
    );
    Ok(())
}

#[test]
fn title_falls_back_to_the_first_heading_block() -> Result<(), Box<dyn std::error::Error>> {
    let document = fixture_document(
        None,
        vec![
            heading("Fallback Heading"),
            paragraph("Lead."),
            paragraph("Body."),
        ],
    )?;

    let text = extract_search_text(&document);

    assert_eq!(
        text,
        SearchText {
            title: "Fallback Heading".to_owned(),
            lead: "Lead.".to_owned(),
            body: "Body.".to_owned(),
        }
    );
    Ok(())
}

#[test]
fn title_is_empty_without_a_title_field_or_any_heading() -> Result<(), Box<dyn std::error::Error>> {
    let document = fixture_document(None, vec![paragraph("Only paragraph.")])?;

    let text = extract_search_text(&document);

    assert_eq!(
        text,
        SearchText {
            title: String::new(),
            lead: "Only paragraph.".to_owned(),
            body: String::new(),
        }
    );
    Ok(())
}

#[test]
fn lead_is_the_first_paragraph_and_body_keeps_later_blocks()
-> Result<(), Box<dyn std::error::Error>> {
    let document = fixture_document(
        Some("Doc Title"),
        vec![
            paragraph("First."),
            heading("Section One"),
            paragraph("Second."),
            heading("Section Two"),
            paragraph("Third."),
        ],
    )?;

    let text = extract_search_text(&document);

    assert_eq!(
        text,
        SearchText {
            title: "Doc Title".to_owned(),
            lead: "First.".to_owned(),
            body: "Second.\n\nSection Two\n\nThird.".to_owned(),
        }
    );
    Ok(())
}

#[test]
fn an_empty_document_yields_an_empty_triple() -> Result<(), Box<dyn std::error::Error>> {
    let document = fixture_document(None, Vec::new())?;

    let text = extract_search_text(&document);

    assert_eq!(
        text,
        SearchText {
            title: String::new(),
            lead: String::new(),
            body: String::new(),
        }
    );
    Ok(())
}
