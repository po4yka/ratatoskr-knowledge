//! The routes that remove an item from the library and bring it back.

use super::by_source::{analyse_note, by_source};
use super::{Fixture, OWNER, STRANGER, TestResult};
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt as _;
use ratatoskr_identifiers::WireTimestamp;
use ratatoskr_knowledge_service::library_router;
use serde_json::{Value, json};
use tower::ServiceExt as _;
use uuid::Uuid;

const REMOVALS: &str = "/internal/library/removals";
const RETURNS: &str = "/internal/library/returns";

async fn post(fixture: &Fixture, path: &str, body: &Value) -> TestResult<(StatusCode, Value)> {
    let request = Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))?;
    let response = library_router(fixture.database.database.clone(), fixture.blobs())
        .oneshot(request)
        .await?;
    assert_eq!(
        response.headers().get(header::CACHE_CONTROL),
        Some(&header::HeaderValue::from_static("no-store"))
    );
    let status = response.status();
    let bytes = response.into_body().collect().await?.to_bytes();
    Ok((status, serde_json::from_slice(&bytes)?))
}

fn removal(tenant: &str, file_id: Uuid) -> Value {
    let now = WireTimestamp::now(); // wall-clock: the database stamps the sources with its own time
    json!({"tenant": tenant, "family": "note", "source_id": file_id, "requested_at": now})
}

fn done(state: &str) -> (StatusCode, Value) {
    (StatusCode::OK, json!({"state": state}))
}

fn refused(status: StatusCode, code: &str) -> (StatusCode, Value) {
    (status, json!({"error": code}))
}

#[tokio::test]
async fn a_removed_note_says_so_until_it_is_brought_back() -> TestResult {
    let fixture = Fixture::create().await?;
    let file_id = Uuid::now_v7();
    let back = json!({"tenant": OWNER, "family": "note", "source_id": file_id});
    let never = refused(StatusCode::NOT_FOUND, "source_not_removed");
    assert_eq!(post(&fixture, RETURNS, &back).await?, never);
    analyse_note(&fixture, file_id, "Oats", 'a').await?;
    let analysis = fixture.output().await?;

    // Another user removes nothing of this one.
    let foreign = post(&fixture, REMOVALS, &removal(STRANGER, file_id)).await?;
    assert_eq!(foreign, done("removed"));
    assert_eq!(
        by_source(&fixture, OWNER, "note", file_id).await?.0,
        StatusCode::OK
    );

    let request = removal(OWNER, file_id);
    for _ in 0..2 {
        assert_eq!(post(&fixture, REMOVALS, &request).await?, done("removed"));
    }
    let path = format!("/internal/analyses/{analysis}?tenant={OWNER}");
    let gone = refused(StatusCode::NOT_FOUND, "analysis_not_found");
    assert_eq!(fixture.get(&path).await?, gone);
    let shown = by_source(&fixture, OWNER, "note", file_id).await?;
    assert_eq!(shown, refused(StatusCode::NOT_FOUND, "source_removed"));

    for _ in 0..2 {
        assert_eq!(post(&fixture, RETURNS, &back).await?, done("returned"));
    }
    assert_eq!(by_source(&fixture, OWNER, "note", file_id).await?, gone);
    analyse_note(&fixture, file_id, "Oats", 'a').await?;
    // A repeated request is still the old one.
    assert_eq!(post(&fixture, REMOVALS, &request).await?, done("removed"));
    assert_eq!(
        by_source(&fixture, OWNER, "note", file_id).await?.0,
        StatusCode::OK
    );
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn an_invalid_request_removes_nothing() -> TestResult {
    let fixture = Fixture::create().await?;
    let valid = removal(OWNER, Uuid::now_v7());
    for (field, value, code) in [
        ("tenant", json!("nobody"), "invalid_tenant"),
        ("family", json!("video"), "invalid_request"),
        ("source_id", json!("x"), "invalid_request"),
        ("requested_at", json!("yesterday"), "invalid_request"),
        // A removal in the future would also refuse what the user sends after it.
        (
            "requested_at",
            json!("2099-01-01T00:00:00Z"),
            "invalid_requested_at",
        ),
        ("reason", json!("x"), "invalid_request"),
    ] {
        let mut body = valid.clone();
        body[field] = value;
        let answer = post(&fixture, REMOVALS, &body).await?;
        assert_eq!(answer, refused(StatusCode::BAD_REQUEST, code), "{field}");
    }
    // Only a source that comes again by itself can be brought back. An article is sent again.
    let article = json!({"tenant": OWNER, "family": "article", "source_id": Uuid::now_v7()});
    assert_eq!(
        post(&fixture, RETURNS, &article).await?,
        refused(StatusCode::BAD_REQUEST, "invalid_family")
    );
    let guards: i64 = sqlx::query_scalar("select count(*) from knowledge.removed_sources")
        .fetch_one(fixture.database.database.pool())
        .await?;
    assert_eq!(guards, 0);
    fixture.database.cleanup().await?;
    Ok(())
}
