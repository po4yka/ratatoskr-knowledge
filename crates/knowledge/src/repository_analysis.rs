//! Durable intake and terminal-fact construction for repository-analysis requests.

use ratatoskr_github_contracts::{
    AnalysisFailureCode, RepositoryAnalysisCompleted, RepositoryAnalysisFailed,
    RepositoryAnalysisRequested,
};
use ratatoskr_identifiers::{ContentDigest, DigestAlgorithm, DigestHex, EntityRef, Extensions};
use sha2::{Digest as _, Sha256};
use sqlx::{Postgres, Transaction};

use crate::removed_sources::admits;
use crate::{
    Database, EventCause, EventOutbox, EventOutboxError, OutboxFact, OutboxSubject,
    PersistenceError,
};

/// Outcome of accepting one repository-analysis request delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepositoryAnalysisAdmission {
    /// The delivery created the one durable pending request for its idempotency key.
    Accepted,
    /// The idempotency key was already present; no second request was created.
    Duplicate,
}

/// Safe repository-analysis intake failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RepositoryAnalysisError {
    /// The supplied idempotency digest identifies different immutable request data.
    #[error("the repository-analysis idempotency digest conflicts with an existing request")]
    IdempotencyConflict,
    /// Knowledge-owned persistence failed.
    #[error("the repository-analysis request could not be persisted")]
    Persistence(#[from] PersistenceError),
    /// A contract value could not be encoded into Knowledge-owned storage.
    #[error("the repository-analysis contract value could not be encoded")]
    Encode(#[source] serde_json::Error),
    /// The terminal fact could not be committed to the outbox.
    #[error("the repository-analysis terminal fact could not be queued")]
    Outbox(#[from] EventOutboxError),
}

impl RepositoryAnalysisError {
    /// Whether the same request can never be stored or settled, however often it is retried.
    ///
    /// A permanent error is a property of the request: a conflicting idempotency digest, an
    /// identity or number the schema cannot represent, or a value that cannot be encoded. Every
    /// other error is the database or the outbox failing and is worth another delivery.
    #[must_use]
    pub const fn is_permanent(&self) -> bool {
        match self {
            Self::IdempotencyConflict
            | Self::Encode(_)
            | Self::Outbox(EventOutboxError::InvalidFact) => true,
            Self::Persistence(error) | Self::Outbox(EventOutboxError::Persistence(error)) => {
                error.is_permanent()
            }
        }
    }
}

/// Consumer and terminal-fact constructor over Knowledge's owned durable state.
#[derive(Debug)]
pub struct RepositoryAnalysisConsumer<'a> {
    database: &'a Database,
}

impl<'a> RepositoryAnalysisConsumer<'a> {
    /// Creates a consumer backed by the supplied Knowledge database.
    #[must_use]
    pub const fn new(database: &'a Database) -> Self {
        Self { database }
    }

    /// Persists one request exactly once by its contract idempotency digest.
    ///
    /// Inference is deliberately not started here: the separate worker applies Knowledge's ledger,
    /// model and blob-access policies after this durable intake has succeeded.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryAnalysisError`] when the immutable contract input cannot be persisted.
    pub async fn accept(
        &self,
        request: &RepositoryAnalysisRequested,
        cause: &EventCause,
    ) -> Result<RepositoryAnalysisAdmission, RepositoryAnalysisError> {
        let request_id = request
            .request_id
            .to_string()
            .parse::<uuid::Uuid>()
            .map_err(|_| PersistenceError::InvalidAnalysisIdentity)?;
        let repository_id = request
            .repository_id
            .to_string()
            .parse::<uuid::Uuid>()
            .map_err(|_| PersistenceError::InvalidAnalysisIdentity)?;
        let github_repository_numeric_id = i64::try_from(request.github_repository_numeric_id)
            .map_err(|_| PersistenceError::ValueOverflow)?;
        let owner = request.owner.to_string();
        let source_revision = serde_json::to_value(&request.source_revision)
            .map_err(RepositoryAnalysisError::Encode)?;
        let repository_attributes = serde_json::to_value(&request.repository_attributes)
            .map_err(RepositoryAnalysisError::Encode)?;
        let inserted = sqlx::query_scalar::<_, uuid::Uuid>(
            "insert into knowledge.repository_analysis_requests (
                request_id, tenant_ref, repository_id, github_repository_numeric_id,
                source_revision, repository_attributes, requested_contract, idempotency_digest_hex,
                cause_event_id, cause_correlation_id, content_digest_hex, requested_at
             ) values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
                       coalesce(to_timestamp($12::bigint / 1000.0), now()))
             on conflict (idempotency_digest_hex) do nothing
             returning request_id",
        )
        .bind(request_id)
        .bind(&owner)
        .bind(repository_id)
        .bind(github_repository_numeric_id)
        .bind(source_revision.clone())
        .bind(repository_attributes.clone())
        .bind("repository_analysis")
        .bind(request.idempotency_key.hex.as_str())
        .bind(cause.event_id)
        .bind(cause.correlation_id.to_wire())
        .bind(repository_digest(request)?.hex.as_str())
        .bind(created_at_ms(request_id))
        .fetch_optional(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        if inserted.is_some() {
            return Ok(RepositoryAnalysisAdmission::Accepted);
        }

        let existing = sqlx::query_as::<
            _,
            (
                uuid::Uuid,
                String,
                uuid::Uuid,
                i64,
                serde_json::Value,
                serde_json::Value,
                String,
            ),
        >(
            "select request_id, tenant_ref, repository_id, github_repository_numeric_id,
                    source_revision, repository_attributes, requested_contract
             from knowledge.repository_analysis_requests
             where idempotency_digest_hex = $1",
        )
        .bind(request.idempotency_key.hex.as_str())
        .fetch_one(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        let is_same_request = existing
            == (
                request_id,
                owner,
                repository_id,
                github_repository_numeric_id,
                source_revision,
                repository_attributes,
                "repository_analysis".to_owned(),
            );
        if is_same_request {
            Ok(RepositoryAnalysisAdmission::Duplicate)
        } else {
            Err(RepositoryAnalysisError::IdempotencyConflict)
        }
    }

    /// Marks the exact pending request complete, commits the terminal fact to the outbox in the
    /// same transaction, and returns the fact.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryAnalysisError`] when owned state cannot be updated.
    pub async fn complete(
        &self,
        request: &RepositoryAnalysisRequested,
        analysis_result_ref: EntityRef,
    ) -> Result<Option<RepositoryAnalysisCompleted>, RepositoryAnalysisError> {
        let fact = RepositoryAnalysisCompleted {
            owner: request.owner,
            repository_id: request.repository_id,
            github_repository_numeric_id: request.github_repository_numeric_id,
            request_id: request.request_id,
            source_revision: request.source_revision.clone(),
            analysis_result_ref: analysis_result_ref.clone(),
            completed_at: ratatoskr_identifiers::WireTimestamp::now(),
            extensions: Extensions::new(),
        };
        let payload = serde_json::to_value(&fact).map_err(RepositoryAnalysisError::Encode)?;
        let settled = self
            .settle(
                request,
                Terminal {
                    state: "completed",
                    analysis_result_ref: Some(&analysis_result_ref),
                    failure_code: None,
                    retryable: None,
                    subject: OutboxSubject::RepositoryAnalysisCompleted,
                    dedupe_suffix: "completed",
                    payload,
                    waiting: None,
                },
            )
            .await?;
        Ok(settled.then_some(fact))
    }

    /// Marks the exact pending request failed, commits the terminal fact to the outbox in the
    /// same transaction, and returns the fact.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryAnalysisError`] when owned state cannot be updated.
    pub async fn fail(
        &self,
        request: &RepositoryAnalysisRequested,
        failure_code: AnalysisFailureCode,
        retryable: bool,
    ) -> Result<Option<RepositoryAnalysisFailed>, RepositoryAnalysisError> {
        self.settle_failed(request, failure_code, retryable, None)
            .await
    }

    /// Answers a request for a repository that the user removed from the library, and stores nothing
    /// else of it. It says whether the repository is removed.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryAnalysisError`] when the answer cannot be queued.
    pub async fn refuse_if_removed(
        &self,
        request: &RepositoryAnalysisRequested,
        cause: &EventCause,
    ) -> Result<bool, RepositoryAnalysisError> {
        let mut transaction = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        let removed = is_removed(&mut transaction, request).await?;
        if removed {
            enqueue_refusal(&mut transaction, refusal(request), cause).await?;
        }
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        Ok(removed)
    }

    /// Whether the user removed the repository of `request` from the library.
    pub(crate) async fn is_removed(
        &self,
        request: &RepositoryAnalysisRequested,
    ) -> Result<bool, PersistenceError> {
        let mut transaction = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        is_removed(&mut transaction, request).await
    }

    /// Ends a request that waits as the delivery `waiting`, because a newer request of the same
    /// repository replaced it. The requester learns that it can ask again, and the fact and the
    /// removal of the waiting delivery commit together.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryAnalysisError`] when owned state cannot be updated.
    pub async fn replace_waiting(
        &self,
        request: &RepositoryAnalysisRequested,
        waiting: uuid::Uuid,
    ) -> Result<(), RepositoryAnalysisError> {
        let code = AnalysisFailureCode::DependencyUnavailable;
        self.settle_failed(request, code, true, Some(waiting))
            .await?;
        Ok(())
    }

    async fn settle_failed(
        &self,
        request: &RepositoryAnalysisRequested,
        failure_code: AnalysisFailureCode,
        retryable: bool,
        waiting: Option<uuid::Uuid>,
    ) -> Result<Option<RepositoryAnalysisFailed>, RepositoryAnalysisError> {
        let fact = RepositoryAnalysisFailed {
            owner: request.owner,
            repository_id: request.repository_id,
            github_repository_numeric_id: request.github_repository_numeric_id,
            request_id: request.request_id,
            source_revision: request.source_revision.clone(),
            failure_code,
            retryable,
            failed_at: ratatoskr_identifiers::WireTimestamp::now(),
            extensions: Extensions::new(),
        };
        let payload = serde_json::to_value(&fact).map_err(RepositoryAnalysisError::Encode)?;
        let settled = self
            .settle(
                request,
                Terminal {
                    state: "failed",
                    analysis_result_ref: None,
                    failure_code: Some(failure_code),
                    retryable: Some(retryable),
                    subject: OutboxSubject::RepositoryAnalysisFailed,
                    dedupe_suffix: "failed",
                    payload,
                    waiting,
                },
            )
            .await?;
        Ok(settled.then_some(fact))
    }

    /// Settles the pending request and queues its fact in one transaction.
    async fn settle(
        &self,
        request: &RepositoryAnalysisRequested,
        terminal: Terminal<'_>,
    ) -> Result<bool, RepositoryAnalysisError> {
        let request_id = request
            .request_id
            .to_string()
            .parse::<uuid::Uuid>()
            .map_err(|_| PersistenceError::InvalidAnalysisIdentity)?;
        let source_revision = serde_json::to_value(&request.source_revision)
            .map_err(RepositoryAnalysisError::Encode)?;
        let mut transaction = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        if let Some(waiting) = terminal.waiting {
            sqlx::query("delete from knowledge.deferred_deliveries where event_id = $1")
                .bind(waiting)
                .execute(&mut *transaction)
                .await
                .map_err(PersistenceError::Query)?;
        }
        let settled: Option<(uuid::Uuid, String)> = sqlx::query_as(
            "update knowledge.repository_analysis_requests
             set state = $2, analysis_result_ref = $3, failure_code = $4, retryable = $5,
                 terminal_at = now()
             where request_id = $1 and tenant_ref = $6 and repository_id = $7
               and github_repository_numeric_id = $8 and source_revision = $9 and state = 'pending'
             returning cause_event_id, cause_correlation_id",
        )
        .bind(request_id)
        .bind(terminal.state)
        .bind(terminal.analysis_result_ref.map(EntityRef::to_wire))
        .bind(terminal.failure_code.map(|code| match code {
            AnalysisFailureCode::SourceUnavailable => "source_unavailable",
            AnalysisFailureCode::ContractInvalid => "contract_invalid",
            AnalysisFailureCode::DependencyUnavailable => "dependency_unavailable",
            AnalysisFailureCode::NotAuthorized => "not_authorized",
            _ => "unknown",
        }))
        .bind(terminal.retryable)
        .bind(request.owner.to_string())
        .bind(
            request
                .repository_id
                .to_string()
                .parse::<uuid::Uuid>()
                .map_err(|_| PersistenceError::InvalidAnalysisIdentity)?,
        )
        .bind(
            i64::try_from(request.github_repository_numeric_id)
                .map_err(|_| PersistenceError::ValueOverflow)?,
        )
        .bind(source_revision)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        let Some((cause_event_id, cause_correlation_id)) = settled else {
            // The request has its fact already. Only the removal of a waiting delivery is left.
            transaction
                .commit()
                .await
                .map_err(PersistenceError::Query)?;
            return Ok(false);
        };
        let cause = EventCause {
            event_id: cause_event_id,
            correlation_id: EntityRef::parse(&cause_correlation_id)
                .map_err(|_| EventOutboxError::InvalidFact)?,
        };
        EventOutbox::enqueue_in(
            &mut transaction,
            &OutboxFact {
                subject: terminal.subject,
                tenant: request.owner,
                aggregate_id: EntityRef::parse(&format!("repository:{}", request.repository_id))
                    .map_err(|_| EventOutboxError::InvalidFact)?,
                correlation_id: cause.correlation_id.clone(),
                causation_id: Some(cause.causation_ref()?),
                payload: terminal.payload,
                dedupe_key: format!("repo:{}:{}", request.request_id, terminal.dedupe_suffix),
            },
        )
        .await?;
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        Ok(true)
    }
}

async fn is_removed(
    transaction: &mut Transaction<'_, Postgres>,
    request: &RepositoryAnalysisRequested,
) -> Result<bool, PersistenceError> {
    let owner = request.owner.to_string();
    let repository = request.repository_id.to_string();
    admits(transaction, &owner, &repository, None)
        .await
        .map(|admitted| !admitted)
        .map_err(PersistenceError::Query)
}

/// The answer to a request for a repository that is not in the library any more. The Catalog must not
/// ask again by itself.
fn refusal(request: &RepositoryAnalysisRequested) -> RepositoryAnalysisFailed {
    RepositoryAnalysisFailed {
        owner: request.owner,
        repository_id: request.repository_id,
        github_repository_numeric_id: request.github_repository_numeric_id,
        request_id: request.request_id,
        source_revision: request.source_revision.clone(),
        failure_code: AnalysisFailureCode::NotAuthorized,
        retryable: false,
        failed_at: ratatoskr_identifiers::WireTimestamp::now(),
        extensions: Extensions::new(),
    }
}

/// Queues a refusal. A request has one failure at most, however often it is refused.
async fn enqueue_refusal(
    transaction: &mut Transaction<'_, Postgres>,
    fact: RepositoryAnalysisFailed,
    cause: &EventCause,
) -> Result<(), RepositoryAnalysisError> {
    EventOutbox::enqueue_in(
        transaction,
        &OutboxFact {
            subject: OutboxSubject::RepositoryAnalysisFailed,
            tenant: fact.owner,
            aggregate_id: EntityRef::parse(&format!("repository:{}", fact.repository_id))
                .map_err(|_| EventOutboxError::InvalidFact)?,
            correlation_id: cause.correlation_id.clone(),
            causation_id: Some(cause.causation_ref()?),
            dedupe_key: format!("repo:{}:failed", fact.request_id),
            payload: serde_json::to_value(&fact).map_err(RepositoryAnalysisError::Encode)?,
        },
    )
    .await?;
    Ok(())
}

/// Refuses every request of the repository that still has no answer. The caller deletes the rows in the
/// same transaction, and the Catalog keeps a request open until a fact answers it.
pub(crate) async fn answer_pending(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_ref: &str,
    repository_id: uuid::Uuid,
) -> Result<(), RepositoryAnalysisError> {
    let pending: Vec<(uuid::Uuid, i64, serde_json::Value, uuid::Uuid, String)> = sqlx::query_as(
        "select request_id, github_repository_numeric_id, source_revision, cause_event_id,
                cause_correlation_id
         from knowledge.repository_analysis_requests
         where tenant_ref = $1 and repository_id = $2 and state = 'pending'
         order by request_id for update",
    )
    .bind(tenant_ref)
    .bind(repository_id)
    .fetch_all(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    let invalid = |_| EventOutboxError::InvalidFact;
    for (request_id, numeric_id, revision, event_id, correlation_id) in pending {
        let fact = RepositoryAnalysisFailed {
            owner: tenant_ref.parse().map_err(invalid)?,
            repository_id: repository_id.to_string().parse().map_err(invalid)?,
            github_repository_numeric_id: u64::try_from(numeric_id)
                .map_err(|_| PersistenceError::ValueOverflow)?,
            request_id: request_id.to_string().parse().map_err(invalid)?,
            source_revision: serde_json::from_value(revision)
                .map_err(RepositoryAnalysisError::Encode)?,
            failure_code: AnalysisFailureCode::NotAuthorized,
            retryable: false,
            failed_at: ratatoskr_identifiers::WireTimestamp::now(),
            extensions: Extensions::new(),
        };
        let cause = EventCause {
            event_id,
            correlation_id: EntityRef::parse(&correlation_id).map_err(invalid)?,
        };
        enqueue_refusal(transaction, fact, &cause).await?;
    }
    Ok(())
}

/// The terminal state of a request together with the fact that announces it.
struct Terminal<'a> {
    state: &'static str,
    analysis_result_ref: Option<&'a EntityRef>,
    failure_code: Option<AnalysisFailureCode>,
    retryable: Option<bool>,
    subject: OutboxSubject,
    dedupe_suffix: &'static str,
    payload: serde_json::Value,
    /// The waiting delivery of the request that is removed with it.
    waiting: Option<uuid::Uuid>,
}

/// The Unix time in milliseconds that an identity of a time-ordered version carries.
fn created_at_ms(request_id: uuid::Uuid) -> Option<i64> {
    let (seconds, nanos) = request_id.get_timestamp()?.to_unix();
    i64::try_from(seconds)
        .ok()?
        .checked_mul(1000)?
        .checked_add(i64::from(nanos / 1_000_000))
}

/// The content digest of the source revision that a request makes.
pub(crate) fn repository_digest(
    request: &RepositoryAnalysisRequested,
) -> Result<ContentDigest, RepositoryAnalysisError> {
    let bytes = serde_json::to_vec(&(&request.source_revision, &request.repository_attributes))
        .map_err(RepositoryAnalysisError::Encode)?;
    let hex = hex::encode(Sha256::digest(bytes));
    Ok(ContentDigest {
        algorithm: DigestAlgorithm::Sha256,
        hex: DigestHex::parse(&hex).map_err(|_| PersistenceError::InvalidSource)?,
    })
}
