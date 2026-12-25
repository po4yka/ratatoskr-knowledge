//! The deliveries that wait in the database: whose turn it is, when a refusal is tried again, and
//! when a failure ends the wait.

use std::time::Duration;

use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::{
    AnalysisWork, DeferReason, DeferredDeliveries, DeletionScope, NewDeferredDelivery, NoteChange,
    NotesInbox, execute_deletion, verify_scope_empty,
};
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const RETRY: Duration = Duration::from_mins(5);

async fn database() -> TestResult<TestDatabase> {
    let database = TestDatabase::create().await?;
    database.database.apply_schema().await?;
    Ok(database)
}

/// Stores a delivery of new work of `tenant` that waits for `reason`, and returns its id.
async fn wait(
    deferred: &DeferredDeliveries<'_>,
    tenant: &str,
    family: &str,
    reason: DeferReason,
) -> TestResult<Uuid> {
    wait_for_work(deferred, tenant, family, reason, AnalysisWork::New).await
}

async fn wait_for_work(
    deferred: &DeferredDeliveries<'_>,
    tenant: &str,
    family: &str,
    reason: DeferReason,
    work: AnalysisWork,
) -> TestResult<Uuid> {
    let event_id = Uuid::now_v7();
    let delivery = NewDeferredDelivery {
        event_id,
        family,
        tenant_ref: tenant,
        source_id: &event_id.to_string(),
        archive_id: None,
        operation_id: None,
        work,
        envelope: b"{}",
    };
    deferred.store(&delivery, reason, RETRY).await?;
    Ok(event_id)
}

async fn exec(database: &TestDatabase, sql: &'static str) -> TestResult {
    sqlx::query(sql).execute(database.database.pool()).await?;
    Ok(())
}

async fn flag(database: &TestDatabase, sql: &'static str) -> TestResult<bool> {
    Ok(sqlx::query_scalar(sql)
        .fetch_one(database.database.pool())
        .await?)
}

/// The order in which the due deliveries are finished.
async fn finished(deferred: &DeferredDeliveries<'_>) -> TestResult<Vec<Uuid>> {
    let (mut order, mut last) = (Vec::new(), String::new());
    while let Some(next) = deferred.next(&last).await? {
        last = next.tenant_ref;
        deferred.finish(next.event_id).await?;
        order.push(next.event_id);
    }
    Ok(order)
}

#[tokio::test]
async fn tenants_take_turns_and_captures_come_before_bulk_work() -> TestResult {
    let database = database().await?;
    let deferred = DeferredDeliveries::new(&database.database);
    let budget = DeferReason::Budget;
    let social = wait(&deferred, "user:a", "social", budget).await?;
    let archive = wait(&deferred, "user:a", "ai_archive", budget).await?;
    let repository = wait(&deferred, "user:a", "repository", budget).await?;
    let note = wait(&deferred, "user:a", "notes_files", budget).await?;
    let document = wait(&deferred, "user:a", "documents", budget).await?;
    let later_document = wait(&deferred, "user:a", "documents", budget).await?;
    let other = wait(&deferred, "user:b", "social", budget).await?;
    assert!(deferred.next("").await?.is_none(), "nothing is due yet");

    deferred.release(budget).await?;

    assert_eq!(
        finished(&deferred).await?,
        [
            document,
            other,
            later_document,
            note,
            repository,
            archive,
            social
        ]
    );
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_budget_refusal_moves_every_budget_delivery_to_the_next_window() -> TestResult {
    let database = database().await?;
    let deferred = DeferredDeliveries::new(&database.database);
    let refused = wait(&deferred, "user:a", "documents", DeferReason::Budget).await?;
    wait(&deferred, "user:b", "social", DeferReason::Budget).await?;
    let operator = wait(&deferred, "user:c", "social", DeferReason::Operator).await?;
    deferred.release(DeferReason::Budget).await?;
    deferred.release(DeferReason::Operator).await?;

    deferred.refuse(refused, DeferReason::Budget, RETRY).await?;

    assert!(
        flag(
            &database,
            "select bool_and(next_attempt_at = date_trunc('day', now()) + interval '1 day')
             from knowledge.deferred_deliveries where reason = 'budget'"
        )
        .await?
    );
    let next = deferred.next("").await?.ok_or("nothing is due")?;
    assert_eq!(next.event_id, operator, "another reason is not moved");
    assert!(next.waited_for_operator);
    database.cleanup().await?;
    Ok(())
}

/// Each kind of work has its own limit, so a refusal says nothing about the other kind.
#[tokio::test]
async fn a_budget_refusal_moves_only_the_same_kind_of_work() -> TestResult {
    let budget = DeferReason::Budget;
    for (refused, other) in [
        (AnalysisWork::Archive, AnalysisWork::New),
        (AnalysisWork::New, AnalysisWork::Archive),
    ] {
        let database = database().await?;
        let deferred = DeferredDeliveries::new(&database.database);
        let first = wait_for_work(&deferred, "user:a", "social", budget, refused).await?;
        wait_for_work(&deferred, "user:b", "social", budget, refused).await?;
        let open = wait_for_work(&deferred, "user:c", "social", budget, other).await?;
        deferred.release(budget).await?;

        deferred.refuse(first, budget, RETRY).await?;

        assert_eq!(finished(&deferred).await?, [open], "{refused:?} is refused");
        assert_eq!(deferred.stats().await?.waiting, 2);
        database.cleanup().await?;
    }
    Ok(())
}

/// The provider refuses both kinds for the same reason.
#[tokio::test]
async fn an_operator_refusal_moves_both_kinds_of_work() -> TestResult {
    let database = database().await?;
    let deferred = DeferredDeliveries::new(&database.database);
    let operator = DeferReason::Operator;
    let first = wait(&deferred, "user:a", "social", operator).await?;
    wait_for_work(
        &deferred,
        "user:b",
        "ai_archive",
        operator,
        AnalysisWork::Archive,
    )
    .await?;
    deferred.release(operator).await?;

    deferred.refuse(first, operator, RETRY).await?;

    assert!(deferred.next("").await?.is_none());
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn new_work_of_a_tenant_comes_before_its_archive_work() -> TestResult {
    let database = database().await?;
    let deferred = DeferredDeliveries::new(&database.database);
    let budget = DeferReason::Budget;
    let archive = AnalysisWork::Archive;
    let conversation = wait_for_work(&deferred, "user:a", "ai_archive", budget, archive).await?;
    let synced = wait_for_work(&deferred, "user:a", "social", budget, archive).await?;
    let saved = wait(&deferred, "user:a", "social", budget).await?;
    let document = wait(&deferred, "user:a", "documents", budget).await?;
    deferred.release(budget).await?;

    assert_eq!(
        finished(&deferred).await?,
        [document, saved, conversation, synced]
    );
    database.cleanup().await?;
    Ok(())
}

/// One delivery asks the provider for all that wait for the operator, also for those that come
/// during the wait.
#[tokio::test]
async fn an_operator_refusal_moves_the_group_and_a_new_one_joins_it() -> TestResult {
    let database = database().await?;
    let deferred = DeferredDeliveries::new(&database.database);
    let operator = DeferReason::Operator;
    let first = wait(&deferred, "user:a", "documents", operator).await?;
    wait(&deferred, "user:b", "documents", operator).await?;
    deferred
        .refuse(first, operator, Duration::from_mins(40))
        .await?;
    wait(&deferred, "user:c", "documents", operator).await?;

    assert!(
        flag(
            &database,
            "select count(distinct next_attempt_at) = 1
                    and min(next_attempt_at) > now() + interval '39 minutes'
             from knowledge.deferred_deliveries"
        )
        .await?
    );
    database.cleanup().await?;
    Ok(())
}

/// A delivery that is refused at each turn goes behind the others. Otherwise one that can never
/// succeed would be the first of every window and stop the rest.
#[tokio::test]
async fn a_delivery_refused_three_times_goes_last() -> TestResult {
    let database = database().await?;
    let deferred = DeferredDeliveries::new(&database.database);
    let stuck = wait(&deferred, "user:a", "documents", DeferReason::Budget).await?;
    let other = wait(&deferred, "user:b", "social", DeferReason::Budget).await?;
    for _ in 0..3 {
        deferred.release(DeferReason::Budget).await?;
        assert_eq!(
            deferred.next("").await?.map(|next| next.event_id),
            Some(stuck)
        );
        deferred.refuse(stuck, DeferReason::Budget, RETRY).await?;
    }
    deferred.release(DeferReason::Budget).await?;
    assert_eq!(finished(&deferred).await?, [other, stuck]);
    database.cleanup().await?;
    Ok(())
}

/// Only this text needs more output, so it alone waits, and longer than for an operator: each retry is
/// a paid call. A new start of the process can have another bound.
#[tokio::test]
async fn a_cut_off_answer_moves_only_itself_to_the_next_day() -> TestResult {
    let database = database().await?;
    let deferred = DeferredDeliveries::new(&database.database);
    let truncated = DeferReason::OutputTruncated;
    let long = wait(&deferred, "user:a", "documents", truncated).await?;
    let other = wait(&deferred, "user:b", "documents", truncated).await?;
    assert!(
        deferred.next("").await?.is_none(),
        "not before the next day"
    );
    deferred.release(truncated).await?;

    deferred.refuse(long, truncated, RETRY).await?;

    assert!(
        flag(
            &database,
            "select bool_and(next_attempt_at = date_trunc('day', now()) + interval '1 day')
             from knowledge.deferred_deliveries where attempts = 1"
        )
        .await?
    );
    assert_eq!(finished(&deferred).await?, [other]);
    database.cleanup().await?;
    Ok(())
}

/// A second store of one event is the redelivery after a crash between the commit and the
/// acknowledgement: it keeps the row and the time since which it waits.
#[tokio::test]
async fn a_second_store_changes_nothing() -> TestResult {
    let database = database().await?;
    let deferred = DeferredDeliveries::new(&database.database);
    let event_id = Uuid::now_v7();
    let mut delivery = NewDeferredDelivery {
        event_id,
        family: "documents",
        tenant_ref: "user:a",
        source_id: "source",
        archive_id: None,
        operation_id: None,
        work: AnalysisWork::New,
        envelope: b"first",
    };
    deferred
        .store(&delivery, DeferReason::Budget, RETRY)
        .await?;
    exec(
        &database,
        "update knowledge.deferred_deliveries set waiting_since = now() - interval '90 seconds'",
    )
    .await?;
    delivery.envelope = b"second";
    deferred
        .store(&delivery, DeferReason::Operator, RETRY)
        .await?;

    let stats = deferred.stats().await?;
    assert_eq!(stats.waiting, 1);
    assert!((90..100).contains(&stats.oldest_seconds));
    deferred.release(DeferReason::Budget).await?;
    let next = deferred.next("").await?.ok_or("nothing is due")?;
    assert_eq!(next.envelope, b"first");
    database.cleanup().await?;
    Ok(())
}

/// Seven days of failures end the wait. The days that it waited for a budget do not count.
#[tokio::test]
async fn only_the_time_of_failures_ends_the_wait() -> TestResult {
    const EIGHT_DAYS_PASS: &str = "update knowledge.deferred_deliveries
        set attempted_at = attempted_at - interval '8 days', next_attempt_at = now()";
    let database = database().await?;
    let deferred = DeferredDeliveries::new(&database.database);
    let id = wait(&deferred, "user:a", "repository", DeferReason::Budget).await?;

    exec(&database, EIGHT_DAYS_PASS).await?;
    let next = deferred.next("").await?.ok_or("nothing is due")?;
    assert!(!next.last_attempt, "it waited for the budget");
    deferred.fail(id, Duration::ZERO).await?;
    let next = deferred.next("").await?.ok_or("nothing is due")?;
    assert!(!next.last_attempt, "this was the first failure");
    assert_eq!(next.attempts, 1);

    exec(&database, EIGHT_DAYS_PASS).await?;
    let next = deferred.next("").await?.ok_or("nothing is due")?;
    assert!(next.last_attempt);
    database.cleanup().await?;
    Ok(())
}

/// Stores a delivery of `source_id` that waits for the budget.
async fn store_in(
    database: &TestDatabase,
    tenant: &str,
    source_id: &str,
    archive_id: Option<&str>,
) -> TestResult {
    let delivery = NewDeferredDelivery {
        event_id: Uuid::now_v7(),
        family: "ai_archive",
        tenant_ref: tenant,
        source_id,
        archive_id,
        operation_id: None,
        work: AnalysisWork::New,
        envelope: b"{}",
    };
    DeferredDeliveries::new(&database.database)
        .store(&delivery, DeferReason::Budget, RETRY)
        .await?;
    Ok(())
}

async fn left(database: &TestDatabase) -> TestResult<Vec<String>> {
    Ok(sqlx::query_scalar(
        "select tenant_ref || ' ' || source_id from knowledge.deferred_deliveries order by 1",
    )
    .fetch_all(database.database.pool())
    .await?)
}

/// The envelope holds the full text of its source, so each deletion takes it and the check after
/// a deletion counts it.
#[tokio::test]
async fn every_deletion_scope_takes_its_waiting_deliveries() -> TestResult {
    let database = database().await?;
    for (tenant, source, archive) in [
        ("user:a", "one", Some("x")),
        ("user:a", "two", Some("x")),
        ("user:a", "three", Some("y")),
        ("user:b", "one", Some("x")),
    ] {
        store_in(&database, tenant, source, archive).await?;
    }
    let source = DeletionScope::Source {
        tenant_ref: "user:a".to_owned(),
        owner_context: "ratatoskr-knowledge".to_owned(),
        source_document_id: "one".to_owned(),
    };
    let archive = DeletionScope::Archive {
        tenant_ref: "user:a".to_owned(),
        ai_archive_id: "x".to_owned(),
    };
    let tenant = DeletionScope::Tenant {
        tenant_ref: "user:a".to_owned(),
    };
    for (scope, rest) in [
        (source, &["user:a three", "user:a two", "user:b one"][..]),
        (archive, &["user:a three", "user:b one"][..]),
        (tenant, &["user:b one"][..]),
    ] {
        assert!(
            verify_scope_empty(&database.database, &scope)
                .await
                .is_err()
        );
        let mut transaction = database.database.pool().begin().await?;
        let counts = execute_deletion(&mut transaction, &scope).await?;
        transaction.commit().await?;
        assert_eq!(counts.deferred_deliveries, 1);
        verify_scope_empty(&database.database, &scope).await?;
        assert_eq!(left(&database).await?, rest);
    }
    let audited: i64 = sqlx::query_scalar(
        "select sum(deferred_deliveries_deleted) from knowledge.deletion_records",
    )
    .fetch_one(database.database.pool())
    .await?;
    assert_eq!(audited, 3);
    database.cleanup().await?;
    Ok(())
}

/// A note that waits for its first analysis has no source revision, and still leaves with its file
/// or its connection.
#[tokio::test]
async fn a_removed_note_does_not_wait_any_more() -> TestResult {
    let database = database().await?;
    let inbox = NotesInbox::new(&database.database);
    let (connection_id, first, second) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    for file_id in [first, second] {
        let change = NoteChange {
            tenant_ref: "user:a",
            connection_id,
            file_id,
            connection_sequence: 1,
        };
        inbox.accept_change(&change).await?;
        store_in(&database, "user:a", &file_id.to_string(), None).await?;
    }
    let deletion = NoteChange {
        tenant_ref: "user:a",
        connection_id,
        file_id: first,
        connection_sequence: 2,
    };
    inbox.accept_deletion(&deletion).await?;
    assert_eq!(left(&database).await?, [format!("user:a {second}")]);
    inbox.accept_disconnection("user:a", connection_id).await?;
    assert_eq!(left(&database).await?, [""; 0]);
    database.cleanup().await?;
    Ok(())
}
