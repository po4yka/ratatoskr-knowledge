//! Transactional outbox of Knowledge's completion facts (XR-021 CONTRACTS.md S09).
//!
//! A fact is inserted in the same transaction as the state change that produced it, so a crash
//! after the change cannot lose the fact. The relay of `ratatoskr-service-runtime` publishes it
//! afterwards. The message id is derived from the natural identity of the fact, so queueing the
//! fact of a redelivery again changes nothing.

use ratatoskr_event_envelope::{EnvelopeSchemaVersion, EventEnvelope};
use ratatoskr_identifiers::{EntityRef, TenantRef, WireTimestamp};
use ratatoskr_service_runtime::{Outbox, OutboxMessage, SchemaName, SchemaNameError};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::{Database, PersistenceError};

/// The inbound event a completion fact is caused by.
///
/// The fact carries the same correlation as the event that started the work, and names the event
/// as its cause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventCause {
    /// Identity of the inbound event.
    pub event_id: Uuid,
    /// Correlation reference of the inbound event, carried unchanged.
    pub correlation_id: EntityRef,
}

impl EventCause {
    /// Takes the cause from an inbound envelope.
    #[must_use]
    pub fn of(envelope: &EventEnvelope) -> Self {
        Self {
            event_id: envelope.event_id.0,
            correlation_id: envelope.correlation_id.clone(),
        }
    }

    /// The `event:<id>` reference a fact names as its causation.
    ///
    /// # Errors
    ///
    /// Returns [`EventOutboxError::InvalidFact`] if the reference cannot be formed.
    pub fn causation_ref(&self) -> Result<EntityRef, EventOutboxError> {
        EntityRef::parse(&format!("event:{}", self.event_id))
            .map_err(|_| EventOutboxError::InvalidFact)
    }
}

/// The closed set of completion facts Knowledge publishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxSubject {
    /// `knowledge.analysis.completed.v1`: a social source was analysed.
    AnalysisCompleted,
    /// `knowledge.ai_archive_analysis.completed.v1`: an archive subject was analysed.
    AiArchiveAnalysisCompleted,
    /// `knowledge.repository_analysis.completed.v1`: a repository request completed.
    RepositoryAnalysisCompleted,
    /// `knowledge.repository_analysis.failed.v1`: a repository request failed.
    RepositoryAnalysisFailed,
    /// `knowledge.deletion.acknowledged.v1`: a deletion fact was applied or refused (XR-021
    /// CONTRACTS.md R5-11).
    DeletionAcknowledged,
    /// `knowledge.channel_digest_recap.completed.v1`: a channel recap was stored.
    ChannelDigestRecapCompleted,
    /// `knowledge.channel_digest_recap.failed.v1`: a channel recap failed for good.
    ChannelDigestRecapFailed,
    /// `platform.operation.reported.v1`: the analysis of a capture ended.
    OperationReported,
    /// `platform.notification.raised.v1`: a user should be told something.
    NotificationRaised,
}

impl OutboxSubject {
    /// The event type. The subject on the bus is `evt.` and this type.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AnalysisCompleted => "knowledge.analysis.completed.v1",
            Self::AiArchiveAnalysisCompleted => "knowledge.ai_archive_analysis.completed.v1",
            Self::RepositoryAnalysisCompleted => "knowledge.repository_analysis.completed.v1",
            Self::RepositoryAnalysisFailed => "knowledge.repository_analysis.failed.v1",
            Self::DeletionAcknowledged => "knowledge.deletion.acknowledged.v1",
            Self::ChannelDigestRecapCompleted => "knowledge.channel_digest_recap.completed.v1",
            Self::ChannelDigestRecapFailed => "knowledge.channel_digest_recap.failed.v1",
            Self::OperationReported => "platform.operation.reported.v1",
            Self::NotificationRaised => "platform.notification.raised.v1",
        }
    }
}

/// What queueing a fact that may already exist did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnqueueOutcome {
    /// The fact was new and was inserted.
    Inserted,
    /// The fact had been published long enough ago to be published again.
    Rearmed,
    /// The fact exists and was left as it was.
    Unchanged,
}

/// One fact to publish, as the producing transaction knows it.
#[derive(Debug, Clone)]
pub struct OutboxFact {
    /// Which fact this is.
    pub subject: OutboxSubject,
    /// The owner of the data the fact concerns.
    pub tenant: TenantRef,
    /// The entity the fact is about.
    pub aggregate_id: EntityRef,
    /// Correlation carried from the inbound event.
    pub correlation_id: EntityRef,
    /// The inbound event that caused the fact.
    pub causation_id: Option<EntityRef>,
    /// The typed payload as a JSON object.
    pub payload: serde_json::Value,
    /// Natural identity of the fact; a second fact with the same key is dropped.
    pub dedupe_key: String,
}

/// The namespace of the message ids that [`OutboxFact::message_id`] derives. It never changes: a
/// new value would give every fact that is queued again a new identity.
const MESSAGE_ID_NAMESPACE: Uuid = Uuid::from_u128(0x6b1f_0c52_8a4e_5d37_9c61_2f70_d3b8_4ea5);

/// The id that a natural key always gives.
pub(crate) fn derived_id(key: &str) -> Uuid {
    Uuid::new_v5(&MESSAGE_ID_NAMESPACE, key.as_bytes())
}

impl OutboxFact {
    /// The identity of the fact on the bus, derived from [`Self::dedupe_key`]. It is the id of the
    /// envelope, the `Nats-Msg-Id` and the key of the outbox row.
    #[must_use]
    pub fn message_id(&self) -> Uuid {
        derived_id(&self.dedupe_key)
    }

    /// The message that carries the fact, with the current time as `occurred_at`.
    fn message(&self) -> Result<OutboxMessage, EventOutboxError> {
        let mut value = serde_json::json!({
            "event_id": self.message_id(),
            "event_type": self.subject.as_str(),
            "occurred_at": WireTimestamp::now(),
            "producer": "ratatoskr-knowledge",
            "aggregate_id": self.aggregate_id,
            "correlation_id": self.correlation_id,
            "tenant_id": self.tenant,
            "schema_version": EnvelopeSchemaVersion::CURRENT,
            "payload": self.payload,
        });
        if let (Some(causation), Some(object)) = (&self.causation_id, value.as_object_mut()) {
            object.insert("causation_id".to_owned(), serde_json::json!(causation));
        }
        let envelope: EventEnvelope =
            serde_json::from_value(value).map_err(|_| EventOutboxError::InvalidFact)?;
        OutboxMessage::event(&envelope).map_err(|_| EventOutboxError::InvalidFact)
    }
}

/// The outbox table in the schema that this service owns.
///
/// # Errors
///
/// Never in practice: the schema name is a constant that the grammar accepts.
pub fn knowledge_outbox() -> Result<Outbox, SchemaNameError> {
    SchemaName::parse("knowledge").map(Outbox::new)
}

/// Safe outbox failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EventOutboxError {
    /// Knowledge-owned storage could not be read or written.
    #[error(transparent)]
    Persistence(#[from] PersistenceError),
    /// The fact does not form a valid envelope.
    #[error("an outbox fact is invalid")]
    InvalidFact,
}

impl EventOutboxError {
    /// Whether the same fact can never be queued, however often it is retried.
    #[must_use]
    pub const fn is_permanent(&self) -> bool {
        match self {
            Self::InvalidFact => true,
            Self::Persistence(error) => error.is_permanent(),
        }
    }
}

/// Outbox over Knowledge's owned storage.
#[derive(Debug)]
pub struct EventOutbox<'a> {
    database: &'a Database,
}

impl<'a> EventOutbox<'a> {
    /// Creates an outbox over the process-owned database.
    #[must_use]
    pub const fn new(database: &'a Database) -> Self {
        Self { database }
    }

    /// Inserts `fact` inside the caller's transaction.
    ///
    /// Returns whether a row was inserted; a fact whose row is still there is dropped. The
    /// relay deletes a published row after 7 days.
    ///
    /// # Errors
    ///
    /// Returns [`EventOutboxError`] when the fact is not valid or the insert fails.
    pub async fn enqueue_in(
        transaction: &mut Transaction<'_, Postgres>,
        fact: &OutboxFact,
    ) -> Result<bool, EventOutboxError> {
        let message = fact.message()?;
        let outbox = knowledge_outbox().map_err(|_| EventOutboxError::InvalidFact)?;
        Ok(outbox
            .enqueue(transaction, &message)
            .await
            .map_err(PersistenceError::Query)?)
    }

    /// Inserts `fact`, or produces it again when it was published more than `rearm_after` ago.
    ///
    /// A new fact is inserted. A repeat of a fact that was published longer ago than
    /// `rearm_after` is set back to unpublished, so the relay sends the stored message again under
    /// the same `Nats-Msg-Id`; a repeat of one that is unpublished or was published more recently
    /// changes nothing.
    ///
    /// # Errors
    ///
    /// Returns [`EventOutboxError`] when the fact is not valid or the write fails.
    pub async fn enqueue_rearm_in(
        transaction: &mut Transaction<'_, Postgres>,
        fact: &OutboxFact,
        rearm_after: std::time::Duration,
    ) -> Result<EnqueueOutcome, EventOutboxError> {
        if Self::enqueue_in(transaction, fact).await? {
            return Ok(EnqueueOutcome::Inserted);
        }
        // `enqueued_at` starts again too: the relay measures from it how long a failing message
        // has been waiting.
        let rearmed = sqlx::query(
            "update knowledge.outbox
             set published_at = null, stream_sequence = null, attempt_count = 0,
                 enqueued_at = clock_timestamp(), next_attempt_at = clock_timestamp()
             where message_id = $1
               and published_at < clock_timestamp() - make_interval(secs => $2::double precision)",
        )
        .bind(fact.message_id())
        .bind(rearm_after.as_secs_f64())
        .execute(&mut **transaction)
        .await
        .map_err(PersistenceError::Query)?;
        Ok(if rearmed.rows_affected() == 1 {
            EnqueueOutcome::Rearmed
        } else {
            EnqueueOutcome::Unchanged
        })
    }

    pub(crate) async fn begin(&self) -> Result<Transaction<'static, Postgres>, EventOutboxError> {
        Ok(self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?)
    }

    pub(crate) async fn commit(
        &self,
        transaction: Transaction<'static, Postgres>,
    ) -> Result<(), EventOutboxError> {
        Ok(transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?)
    }

    /// Inserts `fact` in its own transaction.
    ///
    /// # Errors
    ///
    /// Returns [`EventOutboxError`] when the fact is not valid or the insert fails.
    pub async fn enqueue(&self, fact: &OutboxFact) -> Result<bool, EventOutboxError> {
        let mut transaction = self.begin().await?;
        let inserted = Self::enqueue_in(&mut transaction, fact).await?;
        self.commit(transaction).await?;
        Ok(inserted)
    }
}
