use ratatoskr_identifiers::{
    BlobOwner, BlobRef, ContentDigest, DigestAlgorithm, DocumentId, TenantRef,
};
use uuid::Uuid;

use crate::blob_registry::lock_and_verify;
use crate::deletion_blobs::erase_unregistered;
use crate::removed_sources::admits;
use crate::{BlobStore, Database, PersistenceError};

/// Provider calls one run may spend over all of its deliveries.
///
/// A call that failed transiently (a timeout, a rate limit, a server error) is not spent: it
/// produced no answer and a provider outage lasts as long as it lasts, so it is recorded and never
/// counted (XR-021 CONTRACTS.md R4-05 rule 1). Every other call counts: an answer, an invalid
/// answer, a permanent failure and a call that was abandoned. A delivery makes at most two calls
/// (one retry or one repair), so a run that keeps getting answers it cannot use stops here
/// instead of spending without bound.
pub(crate) const MAX_RUN_ATTEMPTS: i16 = 10;

pub(crate) struct AttemptUpdate<'a> {
    pub raw_response: &'a BlobRef,
    /// The store the reference points into and the bytes the caller still holds, so registering
    /// the reference can restore a blob an eraser removed (`blob_registry`).
    pub blobs: &'a BlobStore,
    pub held_bytes: &'a [u8],
    pub request_id: Option<&'a str>,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub outcome: AttemptOutcome,
    pub validation_code: Option<&'a str>,
    pub duration_ms: i32,
}

/// Immutable source evidence presented to Knowledge.
#[derive(Debug, Clone)]
pub struct SourceReference {
    /// Authorization owner of the source.
    pub tenant: TenantRef,
    /// Bounded context that owns the source document.
    pub owner_context: String,
    /// Archive snapshot identity when this source was derived from an AI archive event.
    pub ai_archive_id: String,
    /// Stable normalized document identity.
    pub document_id: DocumentId,
    /// Digest of the exact Document IR revision.
    pub content_digest: ContentDigest,
    /// Provenance bytes owned by the source service.
    pub source_blob: BlobRef,
}

/// Stored immutable source revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceRevision {
    /// Knowledge-owned revision identity.
    pub id: Uuid,
}

/// Complete immutable identity of one analysis run.
#[derive(Debug, Clone)]
pub struct AnalysisIdentity {
    /// Stored source revision.
    pub source_revision_id: Uuid,
    /// Typed result contract version.
    pub contract_version: String,
    /// Fixed prompt version.
    pub prompt_version: String,
    /// Deterministic context-builder version.
    pub context_builder_version: String,
    /// Provider-neutral model policy identity.
    pub model_policy: String,
}

/// Stored analysis run identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnalysisRun {
    /// Knowledge-owned run identity.
    pub id: Uuid,
}

/// Persisted monotonic analysis state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunState {
    /// The complete identity was accepted.
    Queued,
    /// Deterministic source context was prepared.
    ContextPrepared,
    /// A provider request was started.
    ModelRequested,
    /// Raw response bytes were stored.
    ResponseReceived,
    /// Structural and semantic validation passed.
    SchemaValidated,
    /// One repair call was authorized.
    Repaired,
    /// Accepted output was committed.
    Persisted,
    /// Embeddings were persisted for the accepted output.
    Indexed,
    /// The run reached successful terminal state.
    Completed,
    /// The run reached failed terminal state.
    Failed,
}

/// Why one provider attempt exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptReason {
    /// First provider request.
    Initial,
    /// One retry after a transient failure.
    Retry,
    /// One repair after invalid output.
    Repair,
}

/// Safe durable outcome of one provider attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptOutcome {
    /// The request started and has no response yet.
    Requested,
    /// A retryable provider failure occurred.
    TransientFailure,
    /// A permanent provider failure occurred.
    PermanentFailure,
    /// Raw response bytes were stored.
    ResponseReceived,
    /// Stored response failed validation.
    Invalid,
    /// Stored response was accepted.
    Accepted,
    /// The call was in flight when its executor stopped, so its outcome is unknown.
    Interrupted,
}

/// Safe metadata persisted for one provider call.
#[derive(Debug, Clone)]
pub struct AttemptInput {
    /// Why this call was made.
    pub reason: AttemptReason,
    /// Provider adapter identity.
    pub provider: String,
    /// Concrete upstream model id.
    pub model: String,
    /// Provider-neutral model policy identity.
    pub model_policy: String,
    /// Provider request identity when received.
    pub provider_request_id: Option<String>,
    /// Safe attempt outcome.
    pub outcome: AttemptOutcome,
}

/// Stored provider-attempt identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Attempt {
    /// One-based ordinal unique within the run.
    pub ordinal: i16,
}

impl RunState {
    /// Returns the stable database spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::ContextPrepared => "context_prepared",
            Self::ModelRequested => "model_requested",
            Self::ResponseReceived => "response_received",
            Self::SchemaValidated => "schema_validated",
            Self::Repaired => "repaired",
            Self::Persisted => "persisted",
            Self::Indexed => "indexed",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

impl AttemptReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Initial => "initial",
            Self::Retry => "retry",
            Self::Repair => "repair",
        }
    }
}

impl AttemptOutcome {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Requested => "requested",
            Self::TransientFailure => "transient_failure",
            Self::PermanentFailure => "permanent_failure",
            Self::ResponseReceived => "response_received",
            Self::Invalid => "invalid",
            Self::Accepted => "accepted",
            Self::Interrupted => "interrupted",
        }
    }
}

impl Database {
    pub(crate) async fn update_attempt_failure(
        &self,
        run_id: Uuid,
        ordinal: i16,
        outcome: AttemptOutcome,
        error_class: Option<&'static str>,
        http_status: Option<i16>,
        duration_ms: i32,
    ) -> Result<(), PersistenceError> {
        if !matches!(
            outcome,
            AttemptOutcome::TransientFailure | AttemptOutcome::PermanentFailure
        ) {
            return Err(PersistenceError::InvalidAnalysisIdentity);
        }
        let result = sqlx::query(
            "update knowledge.analysis_attempts
             set outcome = $3, error_class = $4, http_status = $5, duration_ms = $6
             where run_id = $1 and ordinal = $2",
        )
        .bind(run_id)
        .bind(ordinal)
        .bind(outcome.as_str())
        .bind(error_class)
        .bind(http_status)
        .bind(duration_ms)
        .execute(self.pool())
        .await
        .map_err(PersistenceError::Query)?;
        if result.rows_affected() == 1 {
            Ok(())
        } else {
            Err(PersistenceError::InvalidAnalysisIdentity)
        }
    }

    pub(crate) async fn update_attempt(
        &self,
        run_id: Uuid,
        ordinal: i16,
        update: &AttemptUpdate<'_>,
    ) -> Result<(), PersistenceError> {
        let raw_response =
            serde_json::to_value(update.raw_response).map_err(PersistenceError::Encode)?;
        let input_tokens =
            i64::try_from(update.input_tokens).map_err(|_| PersistenceError::ValueOverflow)?;
        let output_tokens =
            i64::try_from(update.output_tokens).map_err(|_| PersistenceError::ValueOverflow)?;
        let mut transaction = self.pool().begin().await.map_err(PersistenceError::Query)?;
        lock_and_verify(
            &mut transaction,
            update.blobs,
            update.raw_response,
            Some(update.held_bytes),
        )
        .await?;
        let result = sqlx::query(
            "update knowledge.analysis_attempts
             set provider_request_id = $3, raw_response = $4,
                 input_tokens = $5, output_tokens = $6,
                 outcome = $7, validation_code = $8, duration_ms = $9
             where run_id = $1 and ordinal = $2",
        )
        .bind(run_id)
        .bind(ordinal)
        .bind(update.request_id)
        .bind(raw_response)
        .bind(input_tokens)
        .bind(output_tokens)
        .bind(update.outcome.as_str())
        .bind(update.validation_code)
        .bind(update.duration_ms)
        .execute(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        if result.rows_affected() != 1 {
            return Err(PersistenceError::InvalidAnalysisIdentity);
        }
        transaction.commit().await.map_err(PersistenceError::Query)
    }

    /// Persists the next attempt ordinal and its safe metadata.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when validation or persistence fails.
    pub async fn record_attempt(
        &self,
        run_id: Uuid,
        input: &AttemptInput,
    ) -> Result<Attempt, PersistenceError> {
        validate_version(&input.provider)?;
        validate_model(&input.model)?;
        validate_version(&input.model_policy)?;
        if input
            .provider_request_id
            .as_ref()
            .is_some_and(|value| value.is_empty() || value.len() > 128)
        {
            return Err(PersistenceError::InvalidAnalysisIdentity);
        }

        let mut transaction = self.pool().begin().await.map_err(PersistenceError::Query)?;
        let present = sqlx::query_scalar::<_, Uuid>(
            "select run_id from knowledge.analysis_runs where run_id = $1 for update",
        )
        .bind(run_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        if present.is_none() {
            return Err(PersistenceError::InvalidAnalysisIdentity);
        }
        let (previous, spent): (i16, i64) = sqlx::query_as(
            "select coalesce(max(ordinal), 0)::smallint,
                    count(*) filter (where outcome <> 'transient_failure')
             from knowledge.analysis_attempts where run_id = $1",
        )
        .bind(run_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        let ordinal = previous
            .checked_add(1)
            .ok_or(PersistenceError::AttemptBudgetExhausted)?;
        if spent >= i64::from(MAX_RUN_ATTEMPTS) {
            return Err(PersistenceError::AttemptBudgetExhausted);
        }
        sqlx::query(
            "insert into knowledge.analysis_attempts (
                run_id, ordinal, reason, provider, model_policy, model,
                provider_request_id, outcome
             ) values ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(run_id)
        .bind(ordinal)
        .bind(input.reason.as_str())
        .bind(&input.provider)
        .bind(&input.model_policy)
        .bind(&input.model)
        .bind(&input.provider_request_id)
        .bind(input.outcome.as_str())
        .execute(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        Ok(Attempt { ordinal })
    }

    /// Applies one expected-state transition.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the update fails.
    pub async fn transition_run(
        &self,
        run_id: Uuid,
        expected: RunState,
        next: RunState,
    ) -> Result<bool, PersistenceError> {
        if !legal_transition(expected, next) {
            return Ok(false);
        }
        let result = sqlx::query(
            "update knowledge.analysis_runs
             set state = $3, updated_at = now()
             where run_id = $1 and state = $2",
        )
        .bind(run_id)
        .bind(expected.as_str())
        .bind(next.as_str())
        .execute(self.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(result.rows_affected() == 1)
    }

    /// Records that every call still marked `requested` lost its executor before it finished.
    pub(crate) async fn mark_requested_attempts_interrupted(
        &self,
        run_id: Uuid,
    ) -> Result<(), PersistenceError> {
        sqlx::query(
            "update knowledge.analysis_attempts set outcome = 'interrupted'
             where run_id = $1 and outcome = 'requested'",
        )
        .bind(run_id)
        .execute(self.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(())
    }

    /// Settles the outcome of an attempt whose stored response was validated after a restart.
    pub(crate) async fn set_attempt_outcome(
        &self,
        run_id: Uuid,
        ordinal: i16,
        outcome: AttemptOutcome,
        validation_code: Option<&str>,
    ) -> Result<(), PersistenceError> {
        let result = sqlx::query(
            "update knowledge.analysis_attempts set outcome = $3, validation_code = $4
             where run_id = $1 and ordinal = $2",
        )
        .bind(run_id)
        .bind(ordinal)
        .bind(outcome.as_str())
        .bind(validation_code)
        .execute(self.pool())
        .await
        .map_err(PersistenceError::Query)?;
        if result.rows_affected() == 1 {
            Ok(())
        } else {
            Err(PersistenceError::InvalidAnalysisIdentity)
        }
    }

    /// Puts a failed run back to `queued` so a later delivery can call the provider again.
    ///
    /// This is the one transition out of `failed`. Only the run driver calls it, and only when the
    /// last call failed for a cause that a later delivery may not meet again, or when no call was
    /// made because the document was refused; the attempt rows stay as the record of what happened.
    pub(crate) async fn reopen_failed_run(&self, run_id: Uuid) -> Result<bool, PersistenceError> {
        let result = sqlx::query(
            "update knowledge.analysis_runs set state = 'queued', failure_code = null, updated_at = now()
             where run_id = $1 and state = 'failed'",
        )
        .bind(run_id)
        .execute(self.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(result.rows_affected() == 1)
    }

    /// Fails a run that no provider call was made for, because its document was refused.
    pub(crate) async fn refuse_run(
        &self,
        run_id: Uuid,
        failure_code: &str,
    ) -> Result<(), PersistenceError> {
        sqlx::query(
            "update knowledge.analysis_runs
             set state = 'failed', failure_code = $2, updated_at = now()
             where run_id = $1 and state in ('queued', 'context_prepared')
               and not exists (select 1 from knowledge.analysis_attempts where run_id = $1)",
        )
        .bind(run_id)
        .bind(failure_code)
        .execute(self.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(())
    }

    /// Returns the existing run for a complete identity or creates it once.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when identity validation or persistence fails.
    pub async fn create_run(
        &self,
        identity: &AnalysisIdentity,
    ) -> Result<AnalysisRun, PersistenceError> {
        for value in [
            &identity.contract_version,
            &identity.prompt_version,
            &identity.context_builder_version,
            &identity.model_policy,
        ] {
            validate_version(value)?;
        }
        let id = Uuid::now_v7();
        let stored_id = sqlx::query_scalar(
            "insert into knowledge.analysis_runs (
                run_id, source_ref_id, contract_version, prompt_version,
                context_builder_version, model_policy
             ) values ($1, $2, $3, $4, $5, $6)
             on conflict (
                source_ref_id, contract_version, prompt_version,
                context_builder_version, model_policy, repeat_number
             ) do update set run_id = knowledge.analysis_runs.run_id
             returning run_id",
        )
        .bind(id)
        .bind(identity.source_revision_id)
        .bind(&identity.contract_version)
        .bind(&identity.prompt_version)
        .bind(&identity.context_builder_version)
        .bind(&identity.model_policy)
        .fetch_one(self.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(AnalysisRun { id: stored_id })
    }

    /// Registers an immutable source revision whose blob another service owns.
    ///
    /// A Knowledge-owned snapshot goes through [`Database::register_snapshot_source`], which
    /// follows the digest-lock protocol of `blob_registry`.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when persistence fails.
    pub async fn register_source(
        &self,
        source: &SourceReference,
    ) -> Result<SourceRevision, PersistenceError> {
        self.insert_source(source, None).await
    }

    /// Registers an immutable source revision whose Knowledge-owned snapshot the caller stored
    /// and still holds, under the digest lock: if an eraser removed the blob in between, `bytes`
    /// are stored again before the reference commits.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when persistence fails or the blob cannot be made present.
    pub(crate) async fn register_snapshot_source(
        &self,
        source: &SourceReference,
        blobs: &BlobStore,
        bytes: &[u8],
    ) -> Result<SourceRevision, PersistenceError> {
        let outcome = self.insert_source(source, Some((blobs, bytes))).await;
        if matches!(outcome, Err(PersistenceError::SourceRemoved)) {
            // The caller stored the snapshot already, and no row will name it.
            erase_unregistered(self, blobs, &source.source_blob).await?;
        }
        outcome
    }

    async fn insert_source(
        &self,
        source: &SourceReference,
        held: Option<(&BlobStore, &[u8])>,
    ) -> Result<SourceRevision, PersistenceError> {
        let owner =
            BlobOwner::parse(&source.owner_context).map_err(|_| PersistenceError::InvalidSource)?;
        // A snapshot is a blob of Knowledge whoever owns the source, for example a repository
        // without a README.
        let blob_owner = if held.is_some() {
            "ratatoskr-knowledge"
        } else {
            owner.as_str()
        };
        if source.source_blob.owner_service.as_str() != blob_owner {
            return Err(PersistenceError::InvalidSource);
        }
        let algorithm = match source.content_digest.algorithm {
            DigestAlgorithm::Sha256 => "sha256",
            _ => return Err(PersistenceError::InvalidSource),
        };
        let blob = serde_json::to_value(&source.source_blob).map_err(PersistenceError::Encode)?;
        let id = Uuid::now_v7();
        let mut transaction = self.pool().begin().await.map_err(PersistenceError::Query)?;
        let tenant_ref = source.tenant.to_string();
        let source_id = source.document_id.to_string();
        // The intake asked already, but the user can remove the source right after that.
        if !admits(&mut transaction, &tenant_ref, &source_id, None)
            .await
            .map_err(PersistenceError::Query)?
        {
            return Err(PersistenceError::SourceRemoved);
        }
        if let Some((blobs, bytes)) = held {
            lock_and_verify(&mut transaction, blobs, &source.source_blob, Some(bytes)).await?;
        }
        // A conflict on either unique constraint resolves to the row that is already there: the
        // identity key, and for the extractor the (tenant, digest) index of XR-021 CONTRACTS.md
        // R5-02 rule 4, which makes a document captured twice one source whatever document id
        // the second event carries.
        let inserted: Option<Uuid> = sqlx::query_scalar(
            "insert into knowledge.source_refs (
                source_ref_id, tenant_ref, owner_context, ai_archive_id, source_document_id,
                content_digest_algorithm, content_digest_hex, source_blob
             ) values ($1, $2, $3, $4, $5, $6, $7, $8)
             on conflict do nothing
             returning source_ref_id",
        )
        .bind(id)
        .bind(source.tenant.to_string())
        .bind(owner.as_str())
        .bind(&source.ai_archive_id)
        .bind(source.document_id.to_string())
        .bind(algorithm)
        .bind(source.content_digest.hex.as_str())
        .bind(blob)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        let stored_id = match inserted {
            Some(stored_id) => stored_id,
            None => sqlx::query_scalar(
                "select source_ref_id from knowledge.source_refs
                 where tenant_ref = $1 and owner_context = $2
                   and content_digest_algorithm = $3 and content_digest_hex = $4
                   and (owner_context = 'ratatoskr-extractor'
                        or (ai_archive_id = $5 and source_document_id = $6))
                 order by created_at, source_ref_id
                 limit 1",
            )
            .bind(source.tenant.to_string())
            .bind(owner.as_str())
            .bind(algorithm)
            .bind(source.content_digest.hex.as_str())
            .bind(&source.ai_archive_id)
            .bind(source.document_id.to_string())
            .fetch_one(&mut *transaction)
            .await
            .map_err(PersistenceError::Query)?,
        };
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        Ok(SourceRevision { id: stored_id })
    }
}

fn validate_version(value: &str) -> Result<(), PersistenceError> {
    let mut characters = value.chars();
    let starts_correctly = characters
        .next()
        .is_some_and(|character| character.is_ascii_lowercase());
    let rest_is_valid = characters.all(|character| {
        character.is_ascii_lowercase()
            || character.is_ascii_digit()
            || matches!(character, '_' | '-')
    });
    if starts_correctly && rest_is_valid && value.len() <= 64 {
        Ok(())
    } else {
        Err(PersistenceError::InvalidAnalysisIdentity)
    }
}

fn validate_model(value: &str) -> Result<(), PersistenceError> {
    let printable = value.len() <= 128 && value.bytes().all(|byte| (33..=126).contains(&byte));
    if printable && !value.is_empty() {
        Ok(())
    } else {
        Err(PersistenceError::InvalidAnalysisIdentity)
    }
}

const fn legal_transition(from: RunState, to: RunState) -> bool {
    matches!(
        (from, to),
        (
            RunState::Queued,
            RunState::ContextPrepared | RunState::Failed
        ) | (
            RunState::ContextPrepared | RunState::Repaired,
            RunState::ModelRequested | RunState::Failed
        ) | (
            RunState::ModelRequested,
            RunState::ResponseReceived | RunState::Failed
        ) | (
            RunState::ResponseReceived,
            RunState::SchemaValidated | RunState::Repaired | RunState::Failed
        ) | (
            RunState::SchemaValidated,
            RunState::Persisted | RunState::Failed
        ) | (RunState::Persisted, RunState::Indexed | RunState::Completed)
    )
}
