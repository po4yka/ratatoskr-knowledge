//! The route that has an item of the library analysed again.

use super::{Fixture, OWNER, STRANGER, TestResult, accept_article, paragraph};
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt as _;
use ratatoskr_knowledge_service::reanalysis_router;
use serde_json::{Value, json};
use tower::ServiceExt as _;
use uuid::Uuid;

async fn post(fixture: &Fixture, works: bool, body: &Value) -> TestResult<(StatusCode, Value)> {
    let request = Request::post("/internal/library/reanalyses")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))?;
    let response = reanalysis_router(fixture.database.database.clone(), works)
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

fn refused(status: StatusCode, code: &str) -> (StatusCode, Value) {
    (status, json!({"error": code}))
}

#[tokio::test]
async fn a_repeat_is_taken_once_and_only_for_the_owner() -> TestResult {
    let fixture = Fixture::create().await?;
    let blocks = vec![paragraph("Quokkas."), paragraph("March.")];
    let id = accept_article(&fixture, blocks, 4_000).await?;
    let first = Uuid::now_v7();
    let body = |tenant: &str, operation: Uuid| json!({"tenant": tenant, "analysis_id": id, "operation_id": operation});

    let absent = refused(StatusCode::NOT_FOUND, "analysis_not_found");
    assert_eq!(post(&fixture, true, &body(STRANGER, first)).await?, absent);
    let mut unknown = body(OWNER, first);
    unknown["analysis_id"] = json!(Uuid::now_v7());
    assert_eq!(post(&fixture, true, &unknown).await?, absent);
    // A process that makes no analysis would never end the operation.
    assert_eq!(
        post(&fixture, false, &body(OWNER, first)).await?,
        refused(StatusCode::SERVICE_UNAVAILABLE, "library_unavailable")
    );

    let taken = (StatusCode::ACCEPTED, json!({"operation_id": first}));
    for operation in [first, first, Uuid::now_v7()] {
        assert_eq!(post(&fixture, true, &body(OWNER, operation)).await?, taken);
    }
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_request_of_another_form_is_refused() -> TestResult {
    let fixture = Fixture::create().await?;
    let valid = json!({
        "tenant": OWNER, "analysis_id": Uuid::now_v7(), "operation_id": Uuid::now_v7()
    });
    for (field, value) in [
        ("tenant", json!(1)),
        ("analysis_id", json!("x")),
        ("operation_id", Value::Null),
        ("reason", json!("x")),
    ] {
        let mut body = valid.clone();
        body[field] = value;
        assert_eq!(
            post(&fixture, true, &body).await?,
            refused(StatusCode::BAD_REQUEST, "invalid_request"),
            "{field}"
        );
    }
    fixture.database.cleanup().await?;
    Ok(())
}
