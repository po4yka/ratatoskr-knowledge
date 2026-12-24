//! The removal of a post, and its order against the captures of the same post.
//!
//! A producer repeats a removal until it is acknowledged, so an old removal can arrive after a
//! newer capture. A removal covers only the captures that its producer recorded before it.
//!
//! The instant of a capture is the one in its event id, a `UUIDv7` that the producer mints when it
//! records the fact, so it has the same clock as `removed_at`. `captured_at` does not serve: for a
//! capture from a browser it is the clock of the browser. A fast one would save a post from the
//! removal that its user asked for, and a slow one would refuse a new capture.

use ratatoskr_identifiers::WireTimestamp;
use ratatoskr_social_contracts::SocialSourceRemoved;
use uuid::Uuid;

use crate::deletion::{Spared, execute_deletion_except};
use crate::{DeletionScope, PersistenceError, SourceInbox, SourceInboxAdmission, SourceInboxError};

/// When the producer recorded the capture `event_id`, to the millisecond. An event id without a
/// time falls back to `captured_at`.
pub(crate) fn capture_instant(event_id: Uuid, captured_at: WireTimestamp) -> jiff::Timestamp {
    (event_id.get_version_num() == 7)
        .then(|| event_id.get_timestamp())
        .flatten()
        .and_then(|minted| {
            let (seconds, nanoseconds) = minted.to_unix();
            jiff::Timestamp::new(
                i64::try_from(seconds).ok()?,
                i32::try_from(nanoseconds).ok()?,
            )
            .ok()
        })
        .unwrap_or_else(|| captured_at.as_jiff())
}

/// Whether a removal of the source covers a capture that was recorded at `made`.
pub(crate) async fn removal_blocks(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_ref: &str,
    source_id: &str,
    made: jiff::Timestamp,
) -> Result<bool, SourceInboxError> {
    let blocked: bool = sqlx::query_scalar(
        "select exists (
             select 1 from knowledge.social_tombstones
             where tenant_ref = $1 and source_id = $2 and removed_at >= $3::timestamptz
         )",
    )
    .bind(tenant_ref)
    .bind(source_id)
    .bind(made.to_string())
    .fetch_one(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    Ok(blocked)
}

impl SourceInbox<'_> {
    /// Claims a social removal and deletes the derived state of its source.
    ///
    /// One transaction claims the removal as a tombstone, drops the source head and its stored
    /// snapshots, and deletes every derived row of the source. A capture that the producer recorded
    /// after the removal stays, with the revision that it delivered. The tombstone stays: it orders
    /// the removal against captures that are delivered late.
    ///
    /// # Errors
    ///
    /// Returns [`SourceInboxError`] when the removal cannot be persisted.
    pub async fn accept_social_removed(
        &self,
        event_id: Uuid,
        removed: &SocialSourceRemoved,
    ) -> Result<SourceInboxAdmission, SourceInboxError> {
        let tenant_ref = removed.owner.to_string();
        let source_id = removed.social_source_id.to_string();
        let reason = serde_json::to_value(removed.reason)
            .map_err(SourceInboxError::Encode)?
            .as_str()
            .map(str::to_owned)
            .ok_or(SourceInboxError::InvalidArchiveFact)?;
        let mut transaction = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        let claimed: Option<Uuid> = sqlx::query_scalar(
            "insert into knowledge.social_tombstones
                 (event_id, tenant_ref, source_id, reason, removed_at)
             values ($1, $2, $3, $4, $5::timestamptz)
             on conflict (event_id) do nothing
             returning event_id",
        )
        .bind(event_id)
        .bind(&tenant_ref)
        .bind(&source_id)
        .bind(reason)
        .bind(removed.removed_at.to_string())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        if claimed.is_none() {
            transaction
                .commit()
                .await
                .map_err(PersistenceError::Query)?;
            return Ok(SourceInboxAdmission::Duplicate);
        }
        let spared = captures_after(&mut transaction, &tenant_ref, &source_id, removed).await?;
        execute_deletion_except(
            &mut transaction,
            &DeletionScope::Source {
                tenant_ref: tenant_ref.clone(),
                owner_context: "ratatoskr-knowledge".to_owned(),
                source_document_id: source_id,
            },
            &spared,
        )
        .await?;
        restore_head(&mut transaction, &tenant_ref, &spared).await?;
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        Ok(SourceInboxAdmission::AcceptedCurrent)
    }
}

/// The stored captures that the producer recorded after `removed`.
async fn captures_after(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_ref: &str,
    source_id: &str,
    removed: &SocialSourceRemoved,
) -> Result<Spared, SourceInboxError> {
    let stored: Vec<(Uuid, String, String)> = sqlx::query_as(
        "select event_id, content_digest_hex, snapshot ->> 'captured_at'
         from knowledge.source_analysis_inbox
         where family = 'social' and tenant_ref = $1 and source_id = $2
         for update",
    )
    .bind(tenant_ref)
    .bind(source_id)
    .fetch_all(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    let mut spared = Spared::default();
    for (event_id, digest, captured_at) in stored {
        let captured_at =
            WireTimestamp::parse(&captured_at).map_err(|_| SourceInboxError::InvalidArchiveFact)?;
        if capture_instant(event_id, captured_at) > removed.removed_at.as_jiff() {
            spared.event_ids.push(event_id);
            spared.digests.push(digest);
        }
    }
    Ok(spared)
}

/// Makes the newest spared capture current when the removal took the current one.
async fn restore_head(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_ref: &str,
    spared: &Spared,
) -> Result<(), SourceInboxError> {
    sqlx::query(
        "insert into knowledge.source_analysis_heads
             (family, tenant_ref, source_id, content_digest_hex, observed_at, inbox_event_id)
         select family, tenant_ref, source_id, content_digest_hex, observed_at, event_id
         from knowledge.source_analysis_inbox
         where tenant_ref = $1 and event_id = any($2)
         order by coalesce(snapshot ->> 'text', '') ~ '\\S' desc, observed_at desc, event_id desc
         limit 1
         on conflict (family, tenant_ref, source_id) do nothing",
    )
    .bind(tenant_ref)
    .bind(&spared.event_ids)
    .execute(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    Ok(())
}
