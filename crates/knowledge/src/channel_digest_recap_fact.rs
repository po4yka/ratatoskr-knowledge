//! The terminal fact of a recap run: the check against its run, and its envelope references.

use ratatoskr_identifiers::EntityRef;
use uuid::Uuid;

use crate::{
    ChannelRecapRunError, ChannelRecapRunState, EventOutboxError, OutboxFact, OutboxSubject,
    PersistenceError,
};

/// What the stored run and its command say about the terminal fact of the run.
#[derive(Debug)]
pub(crate) struct RecapLinkage {
    owner_ref: String,
    digest_run_id: Uuid,
    manifest_digest_hex: String,
    operation_id: Uuid,
    command_id: Uuid,
}

impl RecapLinkage {
    /// Reads the linkage of `recap_run_id` while the run is in `expected`.
    pub(crate) async fn load(
        transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        recap_run_id: Uuid,
        expected: ChannelRecapRunState,
    ) -> Result<Option<Self>, PersistenceError> {
        let row: Option<(String, Uuid, String, Uuid, Uuid)> = sqlx::query_as(
            "select r.owner_ref, r.digest_run_id, r.manifest_digest_hex, i.operation_id,
                    i.command_id
             from knowledge.channel_recap_runs r
             join knowledge.channel_recap_inbox i on i.command_id = r.inbox_command_id
             where r.recap_run_id = $1 and r.state = $2",
        )
        .bind(recap_run_id)
        .bind(expected.as_str())
        .fetch_optional(&mut **transaction)
        .await
        .map_err(PersistenceError::Query)?;
        Ok(row.map(
            |(owner_ref, digest_run_id, manifest_digest_hex, operation_id, command_id)| Self {
                owner_ref,
                digest_run_id,
                manifest_digest_hex,
                operation_id,
                command_id,
            },
        ))
    }

    /// Whether `payload` names the owner, the digest run and the manifest of this run.
    pub(crate) fn matches(&self, payload: &serde_json::Value) -> bool {
        let text = |pointer| payload.pointer(pointer).and_then(serde_json::Value::as_str);
        text("/owner") == Some(self.owner_ref.as_str())
            && text("/digest_run_id") == Some(self.digest_run_id.to_string().as_str())
            && text("/manifest_digest/hex") == Some(self.manifest_digest_hex.as_str())
    }

    /// The outbox fact of `recap_run_id`. A run has one terminal fact, so its id is the identity.
    pub(crate) fn into_fact(
        self,
        recap_run_id: Uuid,
        subject: OutboxSubject,
        payload: serde_json::Value,
    ) -> Result<OutboxFact, ChannelRecapRunError> {
        let reference = |kind: &str, id: Uuid| {
            EntityRef::parse(&format!("{kind}:{id}"))
                .map_err(|_| ChannelRecapRunError::InconsistentFact)
        };
        Ok(OutboxFact {
            subject,
            tenant: self
                .owner_ref
                .parse()
                .map_err(|_| ChannelRecapRunError::InconsistentFact)?,
            aggregate_id: reference("channel-digest-run", self.digest_run_id)?,
            correlation_id: reference("operation", self.operation_id)?,
            causation_id: Some(reference("command", self.command_id)?),
            payload,
            dedupe_key: format!("channel_recap:{recap_run_id}"),
        })
    }
}

impl From<EventOutboxError> for ChannelRecapRunError {
    fn from(error: EventOutboxError) -> Self {
        match error {
            EventOutboxError::Persistence(error) => Self::Persistence(error),
            EventOutboxError::InvalidFact => Self::InconsistentFact,
        }
    }
}
