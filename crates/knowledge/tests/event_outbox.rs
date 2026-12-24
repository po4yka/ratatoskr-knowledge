//! The outbox row that carries a deletion acknowledgement, and the re-arm of a row whose
//! publication the producer did not see (XR-021 CONTRACTS.md R5-11 rules 1 and 2).

use std::time::Duration;

use ratatoskr_event_envelope::{EventEnvelope, EventPayload as _};
use ratatoskr_identifiers::{EntityRef, TenantRef};
use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::{
    DeletionAcknowledgement, EnqueueOutcome, EventCause, EventOutbox, OutboxSubject,
    knowledge_outbox,
};
use ratatoskr_operation_contracts::{
    DeletionAckFamily, DeletionAckOutcome, DeletionAckRefusal, KnowledgeDeletionAcknowledged,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
const TOMBSTONE_EVENT: &str = "018f0000-0000-7000-8000-000000000f01";
const SUBJECT: &str = "ai_conversation:018f0000-0000-7000-8000-000000000403";
const CORRELATION: &str = "operation:018f0000-0000-7000-8000-000000000f02";
const REARM: Duration = Duration::from_mins(1);

fn cause() -> Result<EventCause, Box<dyn std::error::Error>> {
    Ok(EventCause {
        event_id: uuid::Uuid::parse_str(TOMBSTONE_EVENT)?,
        correlation_id: EntityRef::parse(CORRELATION)?,
    })
}

fn applied() -> Result<DeletionAcknowledgement, Box<dyn std::error::Error>> {
    let owner: TenantRef = OWNER.parse()?;
    Ok(DeletionAcknowledgement::applied(
        cause()?,
        DeletionAckFamily::AiArchive,
        owner,
        EntityRef::parse(SUBJECT)?,
    ))
}

async fn age_publication(
    database: &TestDatabase,
    interval: &'static str,
) -> Result<(), sqlx::Error> {
    // The interval is a `&'static str` literal chosen by the test.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "update knowledge.outbox set published_at = now() - interval '{interval}'"
    )))
    .execute(database.database.pool())
    .await?;
    Ok(())
}

async fn outbox_rows(database: &TestDatabase) -> Result<(i64, i64), sqlx::Error> {
    sqlx::query_as(
        "select count(*), count(*) filter (where published_at is null)
         from knowledge.outbox",
    )
    .fetch_one(database.database.pool())
    .await
}

/// The one queued message: its id, its subject and its envelope.
async fn queued(
    database: &TestDatabase,
) -> Result<(uuid::Uuid, String, EventEnvelope), Box<dyn std::error::Error>> {
    let (id, subject, payload): (uuid::Uuid, String, serde_json::Value) =
        sqlx::query_as("select message_id, subject, payload from knowledge.outbox")
            .fetch_one(database.database.pool())
            .await?;
    Ok((id, subject, serde_json::from_value(payload)?))
}

#[tokio::test]
async fn an_acknowledgement_is_stored_and_published_as_a_valid_envelope() -> TestResult {
    let database = TestDatabase::create().await?;
    let outbox = EventOutbox::new(&database.database);

    assert_eq!(
        outbox.acknowledge_deletion(applied()?, REARM).await?,
        EnqueueOutcome::Inserted
    );

    let (message_id, subject, envelope) = queued(&database).await?;
    assert_eq!(
        subject,
        format!("evt.{}", KnowledgeDeletionAcknowledged::EVENT_TYPE)
    );
    assert_eq!(
        envelope.event_type.to_wire(),
        OutboxSubject::DeletionAcknowledged.as_str()
    );
    assert_eq!(envelope.producer.as_str(), "ratatoskr-knowledge");
    assert_eq!(envelope.event_id.0, message_id);
    assert_eq!(envelope.aggregate_id.to_wire(), SUBJECT);
    assert_eq!(envelope.correlation_id.to_wire(), CORRELATION);
    assert_eq!(
        envelope.causation_id.as_ref().map(EntityRef::to_wire),
        Some(format!("event:{TOMBSTONE_EVENT}"))
    );
    assert_eq!(
        envelope.tenant_id.map(|tenant| tenant.to_string()),
        Some(OWNER.to_owned())
    );
    let payload = envelope.payload_as::<KnowledgeDeletionAcknowledged>()?;
    payload.validate()?;
    assert_eq!(payload.acknowledged_event_id.0.to_string(), TOMBSTONE_EVENT);
    assert_eq!(payload.family, DeletionAckFamily::AiArchive);
    assert_eq!(payload.owner.to_string(), OWNER);
    assert_eq!(payload.subject.to_wire(), SUBJECT);
    assert_eq!(payload.outcome, DeletionAckOutcome::Applied);
    assert_eq!(payload.refusal, None);

    // The id comes from the acknowledged event, so it is the same without the first row.
    sqlx::query("delete from knowledge.outbox")
        .execute(database.database.pool())
        .await?;
    outbox.acknowledge_deletion(applied()?, REARM).await?;
    assert_eq!(queued(&database).await?.0, message_id);
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_foreign_subject_is_acknowledged_as_refused() -> TestResult {
    let database = TestDatabase::create().await?;
    let outbox = EventOutbox::new(&database.database);
    let refused = DeletionAcknowledgement::foreign_subject(
        cause()?,
        DeletionAckFamily::Social,
        OWNER.parse()?,
        EntityRef::parse("social_source:018f0000-0000-7000-8000-000000000201")?,
    );

    outbox.acknowledge_deletion(refused, REARM).await?;

    let payload = queued(&database)
        .await?
        .2
        .payload_as::<KnowledgeDeletionAcknowledged>()?;
    assert_eq!(payload.family, DeletionAckFamily::Social);
    assert_eq!(payload.outcome, DeletionAckOutcome::Refused);
    assert_eq!(payload.refusal, Some(DeletionAckRefusal::ForeignSubject));
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_repeat_re_arms_only_a_row_published_longer_ago_than_the_window() -> TestResult {
    let database = TestDatabase::create().await?;
    let outbox = EventOutbox::new(&database.database);

    assert_eq!(
        outbox.acknowledge_deletion(applied()?, REARM).await?,
        EnqueueOutcome::Inserted
    );
    assert_eq!(
        outbox.acknowledge_deletion(applied()?, REARM).await?,
        EnqueueOutcome::Unchanged,
        "an unpublished row is already on its way"
    );
    let (message_id, ..) = queued(&database).await?;
    sqlx::query(
        "update knowledge.outbox set published_at = now(), stream_sequence = 7, attempt_count = 3",
    )
    .execute(database.database.pool())
    .await?;

    assert_eq!(
        outbox.acknowledge_deletion(applied()?, REARM).await?,
        EnqueueOutcome::Unchanged,
        "a row published a moment ago is not produced again"
    );
    assert_eq!(outbox_rows(&database).await?, (1, 0));

    age_publication(&database, "30 seconds").await?;
    assert_eq!(
        outbox.acknowledge_deletion(applied()?, REARM).await?,
        EnqueueOutcome::Unchanged,
        "inside the window"
    );

    age_publication(&database, "2 minutes").await?;
    assert_eq!(
        outbox.acknowledge_deletion(applied()?, REARM).await?,
        EnqueueOutcome::Rearmed
    );
    assert_eq!(
        outbox_rows(&database).await?,
        (1, 1),
        "the same row is unpublished again"
    );
    assert_eq!(
        queued(&database).await?.0,
        message_id,
        "the same id, so the same Nats-Msg-Id"
    );
    let starts_again: bool = sqlx::query_scalar(
        "select attempt_count = 0 and stream_sequence is null and next_attempt_at <= clock_timestamp()
                and enqueued_at > clock_timestamp() - interval '1 minute'
         from knowledge.outbox",
    )
    .fetch_one(database.database.pool())
    .await?;
    assert!(starts_again, "the relay treats it as a new message");

    assert_eq!(
        outbox.acknowledge_deletion(applied()?, REARM).await?,
        EnqueueOutcome::Unchanged,
        "a re-armed row is unpublished again"
    );
    database.cleanup().await?;
    Ok(())
}

/// The relay deletes a published row after 7 days. The producer then still gets its answer.
#[tokio::test]
async fn a_repeat_after_the_published_row_is_gone_is_queued_again() -> TestResult {
    let database = TestDatabase::create().await?;
    let outbox = EventOutbox::new(&database.database);
    outbox.acknowledge_deletion(applied()?, REARM).await?;
    let (first, ..) = queued(&database).await?;
    age_publication(&database, "8 days").await?;
    let mut connection = database.database.pool().acquire().await?;
    let deleted = knowledge_outbox()?
        .delete_published(&mut connection, Duration::from_hours(7 * 24), 10)
        .await?;
    drop(connection);
    assert_eq!(deleted, 1);

    assert_eq!(
        outbox.acknowledge_deletion(applied()?, REARM).await?,
        EnqueueOutcome::Inserted
    );
    assert_eq!(outbox_rows(&database).await?, (1, 1));
    assert_eq!(queued(&database).await?.0, first);
    database.cleanup().await?;
    Ok(())
}
