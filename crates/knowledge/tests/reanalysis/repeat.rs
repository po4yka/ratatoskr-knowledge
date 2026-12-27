//! The repeat that the user asked for.

use ratatoskr_identifiers::{OperationId, WireTimestamp};
use ratatoskr_knowledge::{
    CaptureOperation, CaptureOperations, LibraryFamily, LibrarySource, ProviderError, ReadState,
    ReanalysisError, ReportCause, ScriptedProvider, bring_back, create_tag, read_analysis,
    remove_from_library, set_read_state, tag_analysis, tag_name,
};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::world::{
    CONVERSATION, DOCUMENT, NOTE, OWNER, POST, PROJECT, REPOSITORY, STRANGER, TestResult, World,
    answer_of, answers, article_answer, operation,
};

const RUNS: &str = "select count(*) from knowledge.analysis_runs";
/// The families whose sources their owner services state again without the user.
const SYNCHRONIZED: [LibraryFamily; 5] = [
    LibraryFamily::Social,
    LibraryFamily::AiArchiveConversation,
    LibraryFamily::AiArchiveProject,
    LibraryFamily::Note,
    LibraryFamily::Repository,
];
const OPEN: &str = "select count(*) from knowledge.reanalysis_requests where ended_at is null";

async fn with_article() -> TestResult<(World, Uuid)> {
    let world = World::create().await?;
    world
        .article(&answers(&[article_answer("First.")]), None)
        .await?;
    let first = world.shown().await?;
    Ok((world, first))
}

/// Two clicks give one new analysis and one call. The operation names the result.
#[tokio::test]
async fn two_clicks_repeat_an_article_once() -> TestResult {
    let (world, first) = with_article().await?;

    let asked = [
        world.ask(OWNER, first, operation(1)).await?,
        world.ask(OWNER, first, operation(2)).await?,
        world.ask(OWNER, first, operation(1)).await?,
    ];
    assert_eq!(asked, [operation(1); 3], "every click names the one repeat");

    let provider = answers(&[article_answer("Second.")]);
    assert!(world.step(&provider).await?);
    assert!(!world.step(&provider).await?, "nothing else is due");
    assert_eq!(provider.call_count()?, 1);

    let shown = world.shown().await?;
    assert_ne!(shown, first);
    let view = read_analysis(&world.database.database, OWNER, shown).await?;
    assert_eq!(
        view.result.get("summary").and_then(Value::as_str),
        Some("Second.")
    );
    let report = world.report(operation(1)).await?.ok_or("no report")?;
    assert_eq!(report.get("status"), Some(&json!("succeeded")));
    assert_eq!(
        report.pointer("/results/0"),
        Some(&json!({"result_kind": "knowledge.analysis", "target": format!("analysis:{shown}")}))
    );
    assert_eq!((world.count(RUNS).await?, world.count(OPEN).await?), (2, 0));

    // The same request after its end starts nothing, and a new one does.
    assert_eq!(world.ask(OWNER, first, operation(1)).await?, operation(1));
    assert_eq!(world.count(OPEN).await?, 0);
    assert_eq!(world.ask(OWNER, first, operation(3)).await?, operation(3));
    assert_eq!(world.count(OPEN).await?, 1);
    world.cleanup().await
}

/// The first analysis stays readable and names the newer one.
#[tokio::test]
async fn an_older_analysis_names_the_newer_one() -> TestResult {
    let (world, first) = with_article().await?;
    let database = &world.database.database;
    let newer = |view: ratatoskr_knowledge::AnalysisView| view.newer_analysis_id;
    assert_eq!(newer(read_analysis(database, OWNER, first).await?), None);

    world.ask(OWNER, first, operation(1)).await?;
    world.step(&answers(&[article_answer("Second.")])).await?;

    let shown = world.shown().await?;
    assert_eq!(
        newer(read_analysis(database, OWNER, first).await?),
        Some(shown)
    );
    assert_eq!(newer(read_analysis(database, OWNER, shown).await?), None);
    world.cleanup().await
}

/// The text is the same one, so what the user keeps on it goes to the new analysis, also the read
/// state and the highlights.
#[tokio::test]
async fn the_labels_the_read_state_and_the_highlights_follow() -> TestResult {
    let (world, first) = with_article().await?;
    let pool = world.pool();
    let tag = create_tag(pool, OWNER, tag_name("animals")?).await?;
    tag_analysis(pool, OWNER, tag, first).await?;
    set_read_state(pool, OWNER, first, ReadState::Read).await?;
    sqlx::query(
        "insert into knowledge.highlights
             (highlight_id, tenant_ref, output_id, source_ref_id, block_id, start_offset,
              end_offset, style)
         select gen_random_uuid(), tenant_ref, $1, source_ref_id, gen_random_uuid(), 0, 7, 'yellow'
         from knowledge.source_refs",
    )
    .bind(first)
    .execute(pool)
    .await?;

    for number in 1..=2 {
        world
            .ask(OWNER, world.shown().await?, operation(number))
            .await?;
        assert!(world.step(&answers(&[article_answer("Again.")])).await?);
    }

    let shown = world.shown().await?;
    assert_ne!(shown, first);
    let view = read_analysis(&world.database.database, OWNER, shown).await?;
    assert_eq!((view.tags.len(), view.read_state), (1, ReadState::Read));
    let highlights: Vec<Uuid> = sqlx::query_scalar("select output_id from knowledge.highlights")
        .fetch_all(pool)
        .await?;
    assert_eq!(highlights, [shown]);
    world.cleanup().await
}

/// The analysis that is there stays when the repeat fails, and the operation says why it failed.
#[tokio::test]
async fn a_failed_repeat_keeps_the_analysis() -> TestResult {
    let wrong = json!({"summary": 1});
    let refusals: [(ScriptedProvider, &str); 4] = [
        (
            answers(&[wrong.clone(), wrong]),
            "knowledge.reanalysis.answer_invalid",
        ),
        (
            ScriptedProvider::new([Err(ProviderError::BudgetExhausted)]),
            "knowledge.reanalysis.limit_reached",
        ),
        (
            ScriptedProvider::new([Err(ProviderError::Permanent)]),
            "knowledge.reanalysis.provider_refused",
        ),
        (
            ScriptedProvider::new([Err(ProviderError::OperatorAction)]),
            "knowledge.reanalysis.provider_unavailable",
        ),
    ];
    let (world, first) = with_article().await?;
    for (number, (provider, code)) in (1..).zip(refusals) {
        world.ask(OWNER, first, operation(number)).await?;
        assert!(world.step(&provider).await?);
        assert_eq!(
            world.end(operation(number)).await?,
            ("failed".to_owned(), Some(code.to_owned()))
        );
        assert_eq!(world.shown().await?, first);
        assert_eq!(world.count(OPEN).await?, 0, "{code}");
    }
    // A delivery of the same document finds the analysis and not a failed repeat.
    let provider = answers(&[]);
    world.article(&provider, Some(operation(9))).await?;
    assert_eq!(world.end(operation(9)).await?.0, "succeeded");
    assert_eq!((provider.call_count()?, world.shown().await?), (0, first));
    world.cleanup().await
}

/// A failure that can pass is tried again later, and not for ever.
#[tokio::test]
async fn a_passing_failure_is_tried_again_for_one_hour() -> TestResult {
    let (world, first) = with_article().await?;
    let down =
        || ScriptedProvider::new([Err(ProviderError::Transient), Err(ProviderError::Transient)]);
    let make_due = "update knowledge.reanalysis_requests set next_attempt_at = now()";

    world.ask(OWNER, first, operation(1)).await?;
    assert!(world.step(&down()).await?);
    assert!(!world.step(&down()).await?, "the next try waits");
    assert_eq!(world.report(operation(1)).await?, None);
    sqlx::query(make_due).execute(world.pool()).await?;
    world.step(&answers(&[article_answer("Second.")])).await?;
    assert_eq!(world.end(operation(1)).await?.0, "succeeded");

    let second = world.shown().await?;
    world.ask(OWNER, second, operation(2)).await?;
    sqlx::query(
        "update knowledge.reanalysis_requests set requested_at = now() - interval '61 minutes'",
    )
    .execute(world.pool())
    .await?;
    world.step(&down()).await?;
    assert_eq!(
        world.end(operation(2)).await?,
        (
            "failed".to_owned(),
            Some("knowledge.reanalysis.provider_unavailable".to_owned())
        )
    );
    assert_eq!(world.shown().await?, second);
    world.cleanup().await
}

/// Every family is analysed again from what Knowledge has, without a fact of its owner.
#[tokio::test]
async fn every_family_is_repeated_from_the_stored_text() -> TestResult {
    for family in SYNCHRONIZED {
        let world = World::create().await?;
        world
            .deliver(family, &answers(&[answer_of(family, "First.")]))
            .await?;
        let first = world.shown().await?;
        let before = world.entry().await?;
        let facts = world.count("select count(*) from knowledge.outbox").await?;

        world.ask(OWNER, first, operation(1)).await?;
        let provider = answers(&[answer_of(family, "Second.")]);
        assert!(world.step(&provider).await?, "{family:?}");
        assert_eq!(
            world.end(operation(1)).await?,
            ("succeeded".to_owned(), None),
            "{family:?}"
        );
        assert_ne!(world.shown().await?, first, "{family:?}");
        assert_eq!(world.entry().await?, before, "{family:?} has the same text");
        // The owner service asked for nothing, so it gets no fact: only the operation has one.
        assert_eq!(
            world.count("select count(*) from knowledge.outbox").await?,
            facts + 1,
            "{family:?}"
        );
        world.cleanup().await?;
    }
    Ok(())
}

/// An analysis of another user and an unknown one look the same, and nothing starts.
#[tokio::test]
async fn an_analysis_of_another_user_is_not_found() -> TestResult {
    let (world, first) = with_article().await?;
    for (tenant, analysis) in [(STRANGER, first), (OWNER, operation(7))] {
        assert!(matches!(
            world.ask(tenant, analysis, operation(1)).await,
            Err(ReanalysisError::NotFound)
        ));
    }
    assert_eq!((world.count(RUNS).await?, world.count(OPEN).await?), (1, 0));
    world.cleanup().await
}

/// A cancel ends a repeat that waits, and no call is made for it.
#[tokio::test]
async fn a_cancelled_repeat_makes_no_call() -> TestResult {
    let (world, first) = with_article().await?;
    world.ask(OWNER, first, operation(1)).await?;
    let command = serde_json::from_value(json!({
        "command_id": Uuid::now_v7(), "command_type": "platform.operation.cancel.v1",
        "issued_at": "2026-08-17T10:00:00Z", "producer": "ratatoskr-platform",
        "correlation_id": format!("operation:{}", operation(1)),
        "aggregate_id": format!("operation:{}", operation(1)),
        "tenant_id": OWNER, "schema_version": 1, "payload": {}
    }))?;
    let cancelled = CaptureOperation {
        operation_id: OperationId(operation(1)),
        tenant: OWNER.parse()?,
    };
    CaptureOperations::new(&world.database.database)
        .cancel(&cancelled, &ReportCause::of_command(&command)?)
        .await?;
    assert_eq!(world.end(operation(1)).await?.0, "cancelled");
    let provider = answers(&[article_answer("Second.")]);
    assert!(!world.step(&provider).await?);
    assert_eq!((provider.call_count()?, world.shown().await?), (0, first));
    world.cleanup().await
}

/// The deletion of the item wins over a repeat that is open, and its operation does not stay open.
#[tokio::test]
async fn a_deletion_ends_an_open_repeat() -> TestResult {
    let (world, first) = with_article().await?;
    world.ask(OWNER, first, operation(1)).await?;
    let source = LibrarySource {
        tenant_ref: OWNER,
        family: LibraryFamily::Article,
        source_id: DOCUMENT.parse()?,
    };
    let at = WireTimestamp::parse("2098-01-01T00:00:00Z")?;
    remove_from_library(&world.database.database, &world.blobs(), &source, at).await?;

    assert_eq!(
        world.end(operation(1)).await?,
        (
            "failed".to_owned(),
            Some("knowledge.reanalysis.source_removed".to_owned())
        )
    );
    assert!(!world.step(&answers(&[])).await?);
    // Its request is still known, so a caller that repeats it gets no error.
    assert_eq!(world.ask(OWNER, first, operation(1)).await?, operation(1));
    world.cleanup().await
}

/// After "Bring back" the owner service states the source again. A second fact of the same revision, as
/// a synchronization can make one, is no second paid call.
#[tokio::test]
async fn a_source_that_comes_back_is_analysed_once() -> TestResult {
    for family in SYNCHRONIZED {
        let world = World::create().await?;
        world
            .deliver(family, &answers(&[answer_of(family, "First.")]))
            .await?;
        let source = LibrarySource {
            tenant_ref: OWNER,
            family,
            source_id: match family {
                LibraryFamily::Social => POST,
                LibraryFamily::AiArchiveConversation => CONVERSATION,
                LibraryFamily::AiArchiveProject => PROJECT,
                LibraryFamily::Note => NOTE,
                _ => REPOSITORY,
            }
            .parse()?,
        };
        let database = &world.database.database;
        let at = WireTimestamp::parse("2098-01-01T00:00:00Z")?;
        remove_from_library(database, &world.blobs(), &source, at).await?;
        assert!(bring_back(database, &source).await?, "{family:?}");

        let provider = answers(&[answer_of(family, "Again."), answer_of(family, "Unused.")]);
        for _ in 0..2 {
            world.deliver(family, &provider).await?;
        }
        assert_eq!(provider.call_count()?, 1, "{family:?}");
        assert_eq!(world.count(RUNS).await?, 1, "{family:?}");
        world.cleanup().await?;
    }
    Ok(())
}
