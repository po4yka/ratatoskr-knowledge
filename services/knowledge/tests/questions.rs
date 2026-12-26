//! The question routes over a real database, and the work that the process starts for them.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt as _;
use ratatoskr_knowledge::test_support::{FakeReply, FakeTransport, TestDatabase};
use ratatoskr_knowledge::{Config, ControlledEmbeddings, HttpEmbeddings, Questions};
use ratatoskr_knowledge_service::{
    QuestionsApi, capabilities_router, inference_limiter, questions_router, spawn_questions,
};
use ratatoskr_service_runtime::{Readiness, Supervisor};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt as _;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

async fn call(app: &Router, method: Method, uri: &str, body: &str) -> TestResult<(u16, Value)> {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_owned()))?;
    let response = app.clone().oneshot(request).await?;
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let status = response.status().as_u16();
    let body = response.into_body().collect().await?.to_bytes();
    let body = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body)?
    };
    Ok((status, body))
}

fn asking(tenant: &str, id: Uuid, question: &str) -> String {
    json!({"tenant": tenant, "question_id": id, "question": question}).to_string()
}

#[tokio::test]
async fn a_question_is_taken_read_and_deleted_under_its_tenant() -> TestResult {
    let database = TestDatabase::create().await?;
    let wake = Some(Arc::new(Notify::new()));
    let app = questions_router(QuestionsApi::new(&database.database, wake));
    let id = Uuid::now_v7();
    let ask = asking("user:a", id, "Where is it?");
    let (status, view) = call(&app, Method::POST, "/internal/questions", &ask).await?;
    assert_eq!(status, 202, "{view}");
    assert_eq!(view["question_id"], json!(id));
    assert_eq!(view["question"], "Where is it?");
    assert_eq!(view["state"], "queued");
    assert_eq!(view["families"], json!([]));
    assert!(view["asked_at"].is_string());
    assert!(view.get("answer").is_none() && view.get("failure").is_none());
    let again = call(&app, Method::POST, "/internal/questions", &ask).await?;
    assert_eq!(again, (202, view.clone()));

    let own = format!("/internal/questions/{id}?tenant=user:a");
    let foreign = format!("/internal/questions/{id}?tenant=user:b");
    assert_eq!(call(&app, Method::GET, &own, "").await?, (200, view));
    let missing = (404, json!({"error": "question_not_found"}));
    assert_eq!(call(&app, Method::GET, &foreign, "").await?, missing);
    assert_eq!(call(&app, Method::DELETE, &foreign, "").await?.0, 204);
    assert_eq!(call(&app, Method::GET, &own, "").await?.0, 200);
    assert_eq!(call(&app, Method::DELETE, &own, "").await?.0, 204);
    assert_eq!(call(&app, Method::DELETE, &own, "").await?.0, 204);
    assert_eq!(call(&app, Method::GET, &own, "").await?, missing);
    Ok(())
}

#[tokio::test]
async fn a_wrong_request_gets_a_code_and_no_question() -> TestResult {
    let database = TestDatabase::create().await?;
    let wake = Some(Arc::new(Notify::new()));
    let app = questions_router(QuestionsApi::new(&database.database, wake));
    let id = Uuid::now_v7();
    let too_long = "ы".repeat(1_001);
    let longest = "ы".repeat(1_000);
    let huge = "a".repeat(20_000);
    for (body, status, code) in [
        ("{}".to_owned(), 400, "invalid_parameters"),
        (asking("", id, "Where?"), 400, "invalid_parameters"),
        (asking("user:a", id, &huge), 400, "invalid_parameters"),
        (
            json!({"tenant": "user:a", "question_id": id, "question": "?", "families": ["x"]})
                .to_string(),
            400,
            "invalid_parameters",
        ),
        (asking("user:a", id, " "), 400, "invalid_question"),
        (asking("user:a", id, &too_long), 400, "invalid_question"),
    ] {
        let answer = call(&app, Method::POST, "/internal/questions", &body).await?;
        assert_eq!(answer, (status, json!({"error": code})));
    }
    let body = asking("user:a", id, &longest);
    assert_eq!(
        call(&app, Method::POST, "/internal/questions", &body)
            .await?
            .0,
        202
    );
    let body = asking("user:a", id, "Other?");
    let other = call(&app, Method::POST, "/internal/questions", &body);
    assert_eq!(other.await?, (409, json!({"error": "question_conflict"})));
    for _ in 1..5 {
        let body = asking("user:a", Uuid::now_v7(), "Where?");
        assert_eq!(
            call(&app, Method::POST, "/internal/questions", &body)
                .await?
                .0,
            202
        );
    }
    let body = asking("user:a", Uuid::now_v7(), "Where?");
    let sixth = call(&app, Method::POST, "/internal/questions", &body).await?;
    assert_eq!(sixth, (429, json!({"error": "too_many_questions"})));
    for uri in [
        "/internal/questions/not-an-id?tenant=user:a".to_owned(),
        format!("/internal/questions/{id}"),
    ] {
        assert_eq!(call(&app, Method::GET, &uri, "").await?.0, 400);
    }

    let off = questions_router(QuestionsApi::new(&database.database, None));
    let refused = call(&off, Method::POST, "/internal/questions", &body).await?;
    assert_eq!(refused, (503, json!({"error": "questions_unavailable"})));
    let own = format!("/internal/questions/{id}?tenant=user:a");
    assert_eq!(call(&off, Method::GET, &own, "").await?.0, 200);
    Ok(())
}

/// The pages follow each other also when a question of the page before is deleted.
#[tokio::test]
async fn the_history_shows_the_newest_first_and_only_the_own_ones() -> TestResult {
    let database = TestDatabase::create().await?;
    let app = questions_router(QuestionsApi::new(&database.database, None));
    let ids: Vec<Uuid> = (0..5).map(|_| Uuid::now_v7()).collect();
    // The third and the fourth came at the same time.
    for (id, minute) in ids.iter().zip([1, 2, 3, 3, 4]) {
        sqlx::query(
            r#"insert into knowledge.questions
                 (question_id, tenant_ref, question, families, state, statements, asked_at, finished_at)
             values ($1, 'user:a', 'Where?', '{}', 'answered',
                     '[{"text": "There.", "passages": [1]}]',
                     '2026-01-01'::timestamptz + make_interval(mins => $2, secs => 0.123456), now())"#,
        )
        .bind(id)
        .bind(minute)
        .execute(database.database.pool())
        .await?;
    }
    let page = |query: String| {
        let app = app.clone();
        async move {
            let uri = format!("/internal/questions?tenant={query}");
            call(&app, Method::GET, &uri, "").await
        }
    };
    let shown = |body: &Value| -> Vec<Value> {
        let questions = body["questions"].as_array().cloned().unwrap_or_default();
        questions
            .iter()
            .map(|one| one["question_id"].clone())
            .collect()
    };

    let (status, first) = page("user:a&limit=2".to_owned()).await?;
    assert_eq!(status, 200, "{first}");
    assert_eq!(shown(&first), [json!(ids[4]), json!(ids[3])]);
    let answer = &first["questions"][0]["answer"];
    assert_eq!(
        answer,
        &json!({"statements": [{"text": "There.", "passages": [1]}]})
    );

    Questions::new(&database.database)
        .delete("user:a", ids[3])
        .await?;
    let cursor = first["next_cursor"].as_str().ok_or("no cursor")?;
    let (_, second) = page(format!("user:a&limit=2&cursor={cursor}")).await?;
    assert_eq!(shown(&second), [json!(ids[2]), json!(ids[1])]);
    let cursor = second["next_cursor"].as_str().ok_or("no cursor")?;
    let (_, last) = page(format!("user:a&limit=2&cursor={cursor}")).await?;
    assert_eq!(shown(&last), [json!(ids[0])]);
    assert!(last.get("next_cursor").is_none());

    assert_eq!(shown(&page("user:a".to_owned()).await?.1).len(), 4);
    assert_eq!(
        page("user:b".to_owned()).await?,
        (200, json!({"questions": []}))
    );
    for wrong in [
        "user:a&limit=0",
        "user:a&limit=51",
        "user:a&cursor=x",
        "user:a&cursor=1.x",
        "user:a&cursor=9223372036854775807.019b0000-0000-7000-8000-000000000000",
        "user:a&cursor=-300000000000000000.019b0000-0000-7000-8000-000000000000",
    ] {
        let refused = (400, json!({"error": "invalid_parameters"}));
        assert_eq!(page(wrong.to_owned()).await?, refused, "{wrong}");
    }
    Ok(())
}

/// Platform reads the document to know whether it can offer questions.
#[tokio::test]
async fn the_capabilities_name_questions_only_when_they_are_taken() -> TestResult {
    let database = TestDatabase::create().await?;
    for (wake, names, asked) in [
        (None, json!(["library.search", "library.read_state"]), 503),
        (
            Some(Arc::new(Notify::new())),
            json!(["library.search", "library.read_state", "library.ask"]),
            202,
        ),
    ] {
        let api = QuestionsApi::new(&database.database, wake);
        let app = capabilities_router(&api).merge(questions_router(api));
        let document = call(&app, Method::GET, "/v1/capabilities", "").await?;
        let expected = json!({"service": "knowledge", "capabilities": names});
        assert_eq!(document, (200, expected));
        let body = asking("user:a", Uuid::now_v7(), "Where?");
        let answer = call(&app, Method::POST, "/internal/questions", &body).await?;
        assert_eq!(answer.0, asked);
    }
    Ok(())
}

/// Stores one analysed article of `user:a`.
async fn store(database: &TestDatabase, title: &str, body: &str) -> TestResult {
    sqlx::query(
        "with s as (
             insert into knowledge.source_refs (
                 source_ref_id, tenant_ref, owner_context, source_document_id,
                 content_digest_algorithm, content_digest_hex, source_blob
             ) values ($1, 'user:a', 'owner', $1::text, 'sha256', repeat('a', 64), '{}'::jsonb)),
         r as (
             insert into knowledge.analysis_runs (
                 run_id, source_ref_id, contract_version, prompt_version,
                 context_builder_version, model_policy, state
             ) values ($1, $1, 'article_v1', 'p', 'c', 'm', 'indexed')),
         o as (
             insert into knowledge.analysis_outputs (
                 output_id, run_id, result, raw_response, document, accepted
             ) values ($1, $1, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, true))
         insert into knowledge.search_documents (
             search_document_id, source_ref_id, latest_output_id, tenant_ref,
             owner_context, document_id, title, lead, body, updated_at
         ) values ($1, $1, $1, 'user:a', 'owner', $1, $2, '', $3, now())",
    )
    .bind(Uuid::now_v7())
    .bind(title)
    .bind(body)
    .execute(database.database.pool())
    .await?;
    Ok(())
}

/// The whole way: the route wakes the worker, the worker asks the configured model, and the caller
/// reads the answer.
#[tokio::test]
async fn the_process_answers_a_question_in_the_background() -> TestResult {
    let database = TestDatabase::create().await?;
    store(&database, "Lamp", "The harbour lamp is lit at dusk.").await?;
    let answer = json!({"statements": [{"text": "At dusk.", "passages": [1]}]}).to_string();
    let envelope = json!({
        "id": "gen-1", "model": "vendor/model",
        "choices": [{"finish_reason": "stop",
                     "message": {"role": "assistant", "content": answer}}],
        "usage": {"prompt_tokens": 50, "completion_tokens": 5, "total_tokens": 55},
    });
    let model =
        FakeTransport::start(vec![FakeReply::bytes(200, serde_json::to_vec(&envelope)?)]).await?;
    let base_url = format!("http://{}/", model.local_addr());
    let config = Config::from_environment([
        ("RATATOSKR__QUESTIONS__ENABLED", "true"),
        ("RATATOSKR__PROVIDER__OPENROUTER__API_KEY", "test-only"),
        ("RATATOSKR__PROVIDER__OPENROUTER__MODEL", "vendor/model"),
        ("RATATOSKR__PROVIDER__OPENROUTER__BASE_URL", &base_url),
        (
            "RATATOSKR__PROVIDER__OPENROUTER__INPUT_MICRO_USD_PER_MTOKEN",
            "100000",
        ),
        (
            "RATATOSKR__PROVIDER__OPENROUTER__OUTPUT_MICRO_USD_PER_MTOKEN",
            "400000",
        ),
    ])?;
    let shutdown = CancellationToken::new();
    let mut background = Supervisor::new(Readiness::new(), shutdown.clone());
    let wake = spawn_questions(
        &mut background,
        &config,
        &database.database,
        inference_limiter(&config)?,
        None::<ControlledEmbeddings<HttpEmbeddings>>,
    )?;
    assert!(wake.is_some());
    let app = questions_router(QuestionsApi::new(&database.database, wake));
    let id = Uuid::now_v7();
    let ask = asking("user:a", id, "When is the harbour lamp lit?");
    assert_eq!(
        call(&app, Method::POST, "/internal/questions", &ask)
            .await?
            .0,
        202
    );
    let own = format!("/internal/questions/{id}?tenant=user:a");
    let read = async {
        loop {
            let (status, view) = call(&app, Method::GET, &own, "").await?;
            assert_eq!(status, StatusCode::OK.as_u16());
            if view["finished_at"].is_string() {
                return TestResult::Ok(view);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let view = tokio::time::timeout(Duration::from_secs(20), read).await??;
    assert_eq!(view["state"], "answered", "{view}");
    assert_eq!(view["search"], "text");
    let statement = &view["answer"]["statements"][0];
    assert_eq!(statement, &json!({"text": "At dusk.", "passages": [1]}));
    let passage = &view["answer"]["passages"][0];
    assert_eq!(passage["number"], 1);
    assert_eq!(passage["family"], "article");
    assert_eq!(passage["text"], "The harbour lamp is lit at dusk.");
    shutdown.cancel();
    background.drain(Duration::from_secs(5)).await?;
    Ok(())
}
