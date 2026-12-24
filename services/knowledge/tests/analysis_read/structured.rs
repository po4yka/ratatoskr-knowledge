//! Reading a document with lists, code, quotes and tables.

use super::{Fixture, OWNER, TestResult, accept_article, paragraph};
use axum::http::StatusCode;
use ratatoskr_document_contracts::DocumentBlock;
use serde_json::{Value, json};

fn block(value: Value) -> Result<DocumentBlock, serde_json::Error> {
    serde_json::from_value(value)
}

const FIRST: &str = "018f0000-0000-7000-8000-000000000b01";
const SECOND: &str = "018f0000-0000-7000-8000-000000000b02";

#[tokio::test]
async fn every_kind_is_served_with_its_own_fields() -> TestResult {
    let fixture = Fixture::create().await?;
    let code = json!({"kind": "code", "block_id": FIRST, "language": "c\"><b>", "text": "a\n\tb"});
    let table =
        json!({"kind": "table", "block_id": SECOND, "header": ["A"], "rows": [["1"], [""]]});
    let id = accept_article(
        &fixture,
        vec![block(code.clone())?, block(table.clone())?],
        4_000,
    )
    .await?;

    let analysis = fixture.analysis(id).await?;
    assert_eq!(analysis["citations"][0]["block_id"], SECOND);
    let served = fixture.document(id).await?;
    for (index, mut expected) in [code, table].into_iter().enumerate() {
        expected["in_context"] = true.into();
        expected["continues"] = false.into();
        assert_eq!(served["blocks"][index], expected);
    }
    fixture.database.cleanup().await?;
    Ok(())
}

/// Reads all pages and returns the entries of the block `id`.
async fn entries(fixture: &Fixture, analysis: uuid::Uuid, id: &str) -> TestResult<Vec<Value>> {
    let mut found = Vec::new();
    let mut offset = Some(0);
    while let Some(at) = offset {
        let path = format!("/internal/analyses/{analysis}/document?tenant={OWNER}&offset={at}");
        let (status, body) = fixture.get(&path).await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        let blocks = body
            .get("blocks")
            .and_then(Value::as_array)
            .ok_or("no blocks")?;
        found.extend(
            blocks
                .iter()
                .filter(|entry| entry["block_id"] == id)
                .cloned(),
        );
        offset = body.get("next_offset").and_then(Value::as_u64);
    }
    Ok(found)
}

/// The items or rows of the entries together are the exact block, and only the last entry ends it.
fn joined(entries: &[Value], field: &str) -> Vec<Value> {
    assert!(entries.len() > 1, "the block is split");
    let last = entries.len() - 1;
    for (index, entry) in entries.iter().enumerate() {
        assert_eq!(entry["continues"], json!(index < last));
    }
    entries
        .iter()
        .filter_map(|entry| entry[field].as_array())
        .flatten()
        .cloned()
        .collect()
}

#[tokio::test]
async fn a_list_and_a_table_larger_than_a_page_are_read_in_parts() -> TestResult {
    let fixture = Fixture::create().await?;
    let items: Vec<Value> = (0..9_000)
        .map(
            |index| json!({"depth": index % 3, "text": format!("item {index} {}", "x".repeat(40))}),
        )
        .collect();
    let rows: Vec<Value> = (0..9_000)
        .map(|index| json!([format!("row {index}"), "y".repeat(40)]))
        .collect();
    let id = accept_article(
        &fixture,
        vec![
            paragraph("First."),
            paragraph("Second."),
            block(json!({"kind": "list", "block_id": FIRST, "ordered": true, "items": items}))?,
            block(
                json!({"kind": "table", "block_id": SECOND, "header": ["R", "Y"], "rows": rows}),
            )?,
        ],
        4_000,
    )
    .await?;

    let list = entries(&fixture, id, FIRST).await?;
    assert_eq!(joined(&list, "items"), items);
    assert!(list.iter().all(|entry| entry["ordered"] == true));
    let table = entries(&fixture, id, SECOND).await?;
    assert_eq!(joined(&table, "rows"), rows);
    assert!(
        table
            .iter()
            .all(|entry| entry["header"] == json!(["R", "Y"]))
    );
    fixture.database.cleanup().await?;
    Ok(())
}
