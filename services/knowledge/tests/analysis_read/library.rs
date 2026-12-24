//! The library routes over a real analysis: its tags, its state, its address and its collections.

use super::{Fixture, OWNER, STRANGER, TestResult, accept_article, api_router, paragraph};
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt as _;
use ratatoskr_identifiers::WireTimestamp;
use ratatoskr_knowledge_service::Metrics;
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt as _;

async fn command(
    fixture: &Fixture,
    operation: &str,
    fields: Value,
) -> TestResult<(StatusCode, Value)> {
    let mut body = fields;
    if let Some(object) = body.as_object_mut() {
        object.insert("operation".to_owned(), json!(operation));
        object
            .entry("tenant".to_owned())
            .or_insert_with(|| json!(OWNER));
    }
    let app = api_router(
        fixture.database.database.clone(),
        Arc::new(Metrics::new()),
        None,
        None,
    );
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/user-content/command")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))?,
        )
        .await?;
    let status = response.status();
    let body = response.into_body().collect().await?.to_bytes();
    Ok((status, serde_json::from_slice(&body)?))
}

async fn done(fixture: &Fixture, operation: &str, fields: Value) -> TestResult<Value> {
    let (status, body) = command(fixture, operation, fields).await?;
    assert_eq!(status, StatusCode::OK, "{operation}: {body}");
    Ok(body)
}

async fn read(fixture: &Fixture, path: &str) -> TestResult<Value> {
    let (status, body) = fixture.get(path).await?;
    assert_eq!(status, StatusCode::OK, "{path}: {body}");
    Ok(body)
}

#[tokio::test]
async fn an_analysis_shows_its_tags_and_state() -> TestResult {
    let fixture = Fixture::create().await?;
    let blocks = vec![paragraph("Quokkas."), paragraph("March.")];
    let id = accept_article(&fixture, blocks, 4_000).await?;
    let fresh = fixture.analysis(id).await?;
    assert_eq!(
        (&fresh["tags"], &fresh["read_state"], &fresh["favorite"]),
        (&json!([]), &json!("unread"), &json!(false))
    );

    let tag = done(&fixture, "create_tag", json!({"name": "Animals"})).await?["tag_id"].clone();
    let tagging = json!({"tag_id": tag, "output_id": id});
    done(&fixture, "tag_analysis", tagging.clone()).await?;
    done(
        &fixture,
        "set_analysis_state",
        json!({"output_id": id, "state": {"read_state": "read", "favorite": true}}),
    )
    .await?;
    done(
        &fixture,
        "rename_tag",
        json!({"tag_id": tag, "name": "Fauna"}),
    )
    .await?;
    let shown = fixture.analysis(id).await?;
    assert_eq!(shown["tags"], json!([{"tag_id": tag, "name": "Fauna"}]));
    assert_eq!(shown["read_state"], "read");
    assert_eq!(shown["favorite"], true);
    assert_eq!(
        read(
            &fixture,
            &format!("/internal/user-content/tags?tenant={OWNER}")
        )
        .await?,
        json!({"items": [{"tag_id": tag, "name": "Fauna", "item_count": 1}], "has_more": false})
    );
    let tag_text = tag.as_str().ok_or("no tag id")?;
    let found = format!("/internal/search?tenant={OWNER}&tag_id={tag_text}");
    assert_eq!(
        read(&fixture, &found).await?["results"][0]["analysis_id"],
        json!(id)
    );

    done(&fixture, "untag_analysis", tagging).await?;
    assert_eq!(read(&fixture, &found).await?["results"], json!([]));
    done(&fixture, "delete_tag", json!({"tag_id": tag})).await?;
    let (status, body) = command(&fixture, "delete_tag", json!({"tag_id": tag})).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body, json!({"error": "user_content_not_found"}));
    assert_eq!(fixture.analysis(id).await?["tags"], json!([]));
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_collection_is_listed_renamed_and_removed() -> TestResult {
    let fixture = Fixture::create().await?;
    let blocks = vec![paragraph("Quokkas."), paragraph("March.")];
    let id = accept_article(&fixture, blocks, 4_000).await?;
    let created = done(&fixture, "create_collection", json!({"name": "Trip"})).await?;
    let collection = created["collection_id"].clone();
    let item = json!({"collection_id": collection, "target": {"Analysis": id}});
    done(&fixture, "add_collection_item", item.clone()).await?;
    done(
        &fixture,
        "rename_collection",
        json!({"collection_id": collection, "name": "Island"}),
    )
    .await?;
    let lists = format!("/internal/user-content/collections?tenant={OWNER}");
    let listed = read(&fixture, &lists).await?;
    let updated_at = listed["items"][0]["updated_at"].clone();
    assert!(updated_at.as_str().is_some_and(|at| at.ends_with('Z')));
    assert_eq!(
        listed,
        json!({
            "items": [{"collection_id": collection, "name": "Island", "item_count": 1,
                       "updated_at": updated_at}],
            "has_more": false
        })
    );
    let collection_text = collection.as_str().ok_or("no collection id")?;
    let items = format!(
        "/internal/user-content/collection?tenant={OWNER}&collection_id={collection_text}&limit=5"
    );
    assert_eq!(
        read(&fixture, &items).await?,
        json!({
            "items": [{
                "position": 0,
                "target": {"Analysis": id},
                "analysis_id": id,
                "document_id": "018f0000-0000-7000-8000-000000000a01",
                "title": "Quokka notes",
                "read_state": "unread"
            }],
            "has_more": false,
            "name": "Island",
            "item_count": 1
        })
    );

    let mut foreign = item.clone();
    foreign["tenant"] = json!(STRANGER);
    let (status, _) = command(&fixture, "remove_collection_item", foreign).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    done(&fixture, "remove_collection_item", item).await?;
    let empty = read(&fixture, &items).await?;
    assert_eq!(
        (&empty["items"], &empty["item_count"]),
        (&json!([]), &json!(0))
    );
    done(
        &fixture,
        "delete_collection",
        json!({"collection_id": collection}),
    )
    .await?;
    assert_eq!(fixture.get(&items).await?.0, StatusCode::NOT_FOUND);
    fixture.analysis(id).await?;
    fixture.database.cleanup().await?;
    Ok(())
}

/// The canonical wire form has no zero at the end of the fraction, and its readers refuse another.
#[tokio::test]
async fn a_stored_time_is_answered_in_its_one_wire_form() -> TestResult {
    let fixture = Fixture::create().await?;
    let blocks = vec![paragraph("Quokkas."), paragraph("March.")];
    let id = accept_article(&fixture, blocks, 4_000).await?;
    done(&fixture, "create_collection", json!({"name": "Trip"})).await?;
    let lists = format!("/internal/user-content/collections?tenant={OWNER}");
    for at in [
        "2026-12-24T10:00:00.123456Z",
        "2026-12-24T10:00:00.12345Z",
        "2026-12-24T10:00:00.1Z",
        "2026-12-24T10:00:00Z",
    ] {
        for statement in [
            "update knowledge.analysis_outputs set created_at = $1::timestamptz",
            "update knowledge.collections set updated_at = $1::timestamptz",
        ] {
            sqlx::query(statement)
                .bind(at)
                .execute(fixture.database.database.pool())
                .await?;
        }
        let analysis = fixture.analysis(id).await?;
        let listed = read(&fixture, &lists).await?;
        for answered in [&analysis["analyzed_at"], &listed["items"][0]["updated_at"]] {
            let time: WireTimestamp = serde_json::from_value(answered.clone())?;
            assert_eq!(time.to_wire(), at);
        }
    }
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_wrong_library_request_is_refused() -> TestResult {
    let fixture = Fixture::create().await?;
    for (query, code) in [
        ("tags", "missing_tenant"),
        ("collections?limit=1", "missing_tenant"),
        ("tags?tenant=user:a&limit=0", "invalid_parameters"),
        ("tags?tenant=user:a&limit=101", "invalid_parameters"),
        ("collections?tenant=user:a&offset=-1", "invalid_parameters"),
        ("tags?tenant=user:a&page=2", "invalid_parameters"),
        ("collection?tenant=user:a", "missing_tenant_or_collection"),
        (
            "collection?tenant=user:a&collection_id=x",
            "invalid_parameters",
        ),
    ] {
        let (status, body) = fixture
            .get(&format!("/internal/user-content/{query}"))
            .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
        assert_eq!(body["error"], code, "{query}");
    }
    let (status, body) = command(&fixture, "rename_tag", json!({"name": "x"})).await?;
    assert_eq!(
        (status, &body["error"]),
        (StatusCode::BAD_REQUEST, &json!("invalid_json"))
    );
    fixture.database.cleanup().await?;
    Ok(())
}
