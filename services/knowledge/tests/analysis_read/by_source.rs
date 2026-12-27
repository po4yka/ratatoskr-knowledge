//! The way from a source to the analysis that search shows for it.

use super::{Fixture, OWNER, STRANGER, TestResult, answer, digest};
use axum::http::StatusCode;
use ratatoskr_knowledge::{
    DeferReason, DeferredDeliveries, FamilyPipeline, NewDeferredDelivery, NoteRevision,
};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

/// Analyses one revision of the note `file_id`.
pub(super) async fn analyse_note(
    fixture: &Fixture,
    file_id: Uuid,
    name: &str,
    digit: char,
) -> TestResult {
    let provider = answer(&json!({
        "summary": "A plan.", "topics": [], "evidence_excerpt": "Buy oats"
    }));
    let text = "Buy oats.".to_owned();
    FamilyPipeline::new(
        &fixture.database.database,
        &provider,
        &fixture.blobs(),
        Duration::from_secs(1),
    )
    .execute_note(&NoteRevision {
        tenant: OWNER.parse()?,
        file_id,
        path: format!("{name}.md"),
        blob: serde_json::from_value(json!({
            "owner_service": "ratatoskr-notes", "digest": digest(digit),
            "media_type": "text/markdown", "length_bytes": text.len()
        }))?,
        text,
    })
    .await?;
    Ok(())
}

pub(super) async fn by_source(
    fixture: &Fixture,
    tenant: &str,
    family: &str,
    source_id: Uuid,
) -> TestResult<(StatusCode, Value)> {
    fixture
        .get(&format!(
            "/internal/analyses/by-source?tenant={tenant}&family={family}&source_id={source_id}"
        ))
        .await
}

fn none() -> (StatusCode, Value) {
    (
        StatusCode::NOT_FOUND,
        json!({"error": "analysis_not_found"}),
    )
}

#[tokio::test]
async fn a_source_leads_to_the_analysis_that_search_shows() -> TestResult {
    let fixture = Fixture::create().await?;
    let file_id = Uuid::now_v7();
    analyse_note(&fixture, file_id, "Plan", 'a').await?;
    let first = fixture.output().await?;
    fixture
        .assert_found_by_source(first, "note", &file_id.to_string(), "Plan")
        .await?;

    analyse_note(&fixture, file_id, "New plan", 'b').await?;
    let second: Uuid = sqlx::query_scalar(
        "select output_id from knowledge.analysis_outputs where output_id <> $1",
    )
    .bind(first)
    .fetch_one(fixture.database.database.pool())
    .await?;
    fixture
        .assert_found_by_source(second, "note", &file_id.to_string(), "New plan")
        .await?;

    for (tenant, family, source_id) in [
        (STRANGER, "note", file_id),
        (OWNER, "repository", file_id),
        (OWNER, "note", Uuid::now_v7()),
    ] {
        assert_eq!(
            by_source(&fixture, tenant, family, source_id).await?,
            none()
        );
    }
    fixture.database.cleanup().await?;
    Ok(())
}

/// A first analysis that waits for a budget or an operator is told apart from none, and only for
/// its own tenant and family.
#[tokio::test]
async fn a_source_whose_first_analysis_waits_says_so() -> TestResult {
    let fixture = Fixture::create().await?;
    let file_id = Uuid::now_v7();
    let source_id = file_id.to_string();
    DeferredDeliveries::new(&fixture.database.database)
        .store(
            &NewDeferredDelivery {
                event_id: Uuid::now_v7(),
                family: "notes_files",
                tenant_ref: OWNER,
                source_id: &source_id,
                archive_id: None,
                operation_id: None,
                work: ratatoskr_knowledge::AnalysisWork::New,
                envelope: b"{}",
            },
            DeferReason::Budget,
            Duration::from_secs(300),
        )
        .await?;
    let waits = (StatusCode::NOT_FOUND, json!({"error": "analysis_waits"}));
    assert_eq!(by_source(&fixture, OWNER, "note", file_id).await?, waits);
    assert_eq!(
        by_source(&fixture, STRANGER, "note", file_id).await?,
        none()
    );
    assert_eq!(by_source(&fixture, OWNER, "social", file_id).await?, none());

    // The last analysis is served while a newer revision waits.
    analyse_note(&fixture, file_id, "Plan", 'a').await?;
    let id = fixture.output().await?;
    fixture
        .assert_found_by_source(id, "note", &source_id, "Plan")
        .await?;
    fixture.database.cleanup().await?;
    Ok(())
}

/// Conversations and projects wait in one family of deliveries, and each is told by its own name.
#[tokio::test]
async fn a_waiting_project_is_not_a_waiting_conversation() -> TestResult {
    let fixture = Fixture::create().await?;
    let (event_id, project) = (Uuid::now_v7(), Uuid::now_v7());
    let source_id = project.to_string();
    sqlx::query(
        "insert into knowledge.source_analysis_inbox
             (event_id, subject, family, tenant_ref, archive_id, source_id, content_digest_hex,
              observed_at, snapshot)
         values ($1, 'ai_archive.project.added.v1', 'ai_archive', $2, 'x', $3, repeat('a', 64),
                 now(), '{}')",
    )
    .bind(event_id)
    .bind(OWNER)
    .bind(&source_id)
    .execute(fixture.database.database.pool())
    .await?;
    DeferredDeliveries::new(&fixture.database.database)
        .store(
            &NewDeferredDelivery {
                event_id,
                family: "ai_archive",
                tenant_ref: OWNER,
                source_id: &source_id,
                archive_id: Some("x"),
                operation_id: None,
                work: ratatoskr_knowledge::AnalysisWork::New,
                envelope: b"{}",
            },
            DeferReason::Operator,
            Duration::from_secs(300),
        )
        .await?;
    let waits = (StatusCode::NOT_FOUND, json!({"error": "analysis_waits"}));
    assert_eq!(
        by_source(&fixture, OWNER, "ai_archive_project", project).await?,
        waits
    );
    assert_eq!(
        by_source(&fixture, OWNER, "ai_archive_conversation", project).await?,
        none()
    );
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_wrong_request_for_a_source_is_refused() -> TestResult {
    let fixture = Fixture::create().await?;
    let id = Uuid::now_v7();
    for (query, code) in [
        (format!("family=note&source_id={id}"), "missing_tenant"),
        (format!("tenant={OWNER}&source_id={id}"), "invalid_family"),
        (
            format!("tenant={OWNER}&family=article&source_id={id}"),
            "invalid_family",
        ),
        (format!("tenant={OWNER}&family=note"), "invalid_source_id"),
        (
            format!("tenant={OWNER}&family=note&source_id=42"),
            "invalid_source_id",
        ),
        (
            format!("tenant={OWNER}&family=note&source_id={id}&x=1"),
            "invalid_parameters",
        ),
    ] {
        let refused = fixture
            .get(&format!("/internal/analyses/by-source?{query}"))
            .await?;
        assert_eq!(
            refused,
            (StatusCode::BAD_REQUEST, json!({"error": code})),
            "{query}"
        );
    }
    fixture.database.cleanup().await?;
    Ok(())
}
