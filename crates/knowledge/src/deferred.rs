//! Deliveries that wait in the database for a spend budget or an operator, and not on the bus.
//!
//! The stream drops a message after 7 days, and one waiting message holds up its durable. So the
//! envelope is stored, the message is acknowledged, and a worker gives the same bytes to the same
//! handler later. The envelope can hold the full text of a source: it never enters a log.

use std::time::Duration;

use uuid::Uuid;

use crate::removed_sources::admits;
use crate::{AnalysisWork, Database, PersistenceError};

/// How long a waiting delivery may fail for another reason than a refusal before it is given up,
/// like a message on the stream. The time that it waited for a budget or an operator is not part
/// of it.
const GIVE_UP_AFTER: Duration = Duration::from_hours(7 * 24);

/// A delivery that was refused or failed this often goes behind all others, so that one which can
/// never succeed does not keep the rest waiting.
const TURNS_BEFORE_LAST: i32 = 3;

/// Why a delivery waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeferReason {
    /// A spend ceiling refused the call. The next window lifts it.
    Budget,
    /// The call is larger than a whole spend ceiling. It waits like a budget refusal, for an operator
    /// who raises the ceiling and starts the process again, but a smaller call can still fit.
    Ceiling,
    /// The provider refused the call for a reason that only an operator can fix.
    Operator,
    /// The output bound cut the answer off. Settings are read at the start of the process, so a retry
    /// before it is only for an answer that comes out shorter: it is one paid call a day.
    OutputTruncated,
}

impl DeferReason {
    /// The closed name for storage and the log.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Budget | Self::Ceiling => "budget",
            Self::Operator => "operator",
            Self::OutputTruncated => "output_truncated",
        }
    }
}

/// A delivery to store before its message is acknowledged.
#[derive(Debug, Clone, Copy)]
pub struct NewDeferredDelivery<'a> {
    /// The id of the event.
    pub event_id: Uuid,
    /// The ingest family that handles it.
    pub family: &'a str,
    /// The owner of the source.
    pub tenant_ref: &'a str,
    /// The source, in the spelling that a deletion of the source uses.
    pub source_id: &'a str,
    /// The archive of the source, for the AI archive family.
    pub archive_id: Option<&'a str>,
    /// The operation of the user who waits for the analysis.
    pub operation_id: Option<Uuid>,
    /// Which spend limit pays for the analysis.
    pub work: AnalysisWork,
    /// The message as it was delivered.
    pub envelope: &'a [u8],
}

/// A waiting delivery whose next attempt is due.
pub struct DeferredDelivery {
    /// The id of the event.
    pub event_id: Uuid,
    /// The ingest family that handles it.
    pub family: String,
    /// The owner of the source.
    pub tenant_ref: String,
    /// The message as it was delivered.
    pub envelope: Vec<u8>,
    /// Whether an operator refusal is what it waited for.
    pub waited_for_operator: bool,
    /// How often an attempt from the table did not end it.
    pub attempts: u32,
    /// Whether it failed for so long that another failure ends it.
    pub last_attempt: bool,
}

impl std::fmt::Debug for DeferredDelivery {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DeferredDelivery")
            .field("event_id", &self.event_id)
            .field("family", &self.family)
            .finish_non_exhaustive()
    }
}

/// What the operator sees of the waiting deliveries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeferredStats {
    /// How many wait.
    pub waiting: i64,
    /// How many seconds the oldest one waits, or 0 when none does.
    pub oldest_seconds: i64,
}

/// The waiting deliveries over Knowledge-owned storage.
#[derive(Debug)]
pub struct DeferredDeliveries<'a> {
    database: &'a Database,
}

impl<'a> DeferredDeliveries<'a> {
    /// The waiting deliveries of `database`.
    #[must_use]
    pub const fn new(database: &'a Database) -> Self {
        Self { database }
    }

    /// Stores a refused delivery. A delivery that is stored already stays as it is.
    ///
    /// It is due at the start of the next UTC day after a budget refusal or a cut off answer. After an
    /// operator refusal it joins the others that wait for the operator, or is due after `retry` when it is the first.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError::SourceRemoved`] when the user removed the source from the library
    /// in the meantime, and another [`PersistenceError`] when the row cannot be written.
    pub async fn store(
        &self,
        delivery: &NewDeferredDelivery<'_>,
        reason: DeferReason,
        retry: Duration,
    ) -> Result<(), PersistenceError> {
        let mut transaction = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        // The envelope has the whole text of the source.
        if !admits(
            &mut transaction,
            delivery.tenant_ref,
            delivery.source_id,
            None,
        )
        .await
        .map_err(PersistenceError::Query)?
        {
            return Err(PersistenceError::SourceRemoved);
        }
        sqlx::query(
            "insert into knowledge.deferred_deliveries
                 (event_id, family, tenant_ref, source_id, archive_id, envelope, reason,
                  operation_id, work, next_attempt_at)
             values ($1, $2, $3, $4, $5, $6, $7, $9, $10,
                 case when $7 in ('budget', 'output_truncated')
                      then date_trunc('day', now()) + interval '1 day'
                 else coalesce(
                     (select min(next_attempt_at) from knowledge.deferred_deliveries
                      where reason = 'operator' and next_attempt_at > now()),
                     now() + make_interval(secs => $8::double precision)) end)
             on conflict (event_id) do nothing",
        )
        .bind(delivery.event_id)
        .bind(delivery.family)
        .bind(delivery.tenant_ref)
        .bind(delivery.source_id)
        .bind(delivery.archive_id)
        .bind(delivery.envelope)
        .bind(reason.as_str())
        .bind(retry.as_secs_f64())
        .bind(delivery.operation_id)
        .bind(delivery.work.as_str())
        .execute(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        transaction.commit().await.map_err(PersistenceError::Query)
    }

    /// Makes every delivery due that waits for `reason`: the process started, or the operator
    /// fixed the refusal.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the rows cannot be written.
    pub async fn release(&self, reason: DeferReason) -> Result<(), PersistenceError> {
        sqlx::query(
            "update knowledge.deferred_deliveries set next_attempt_at = now()
             where reason = $1 and next_attempt_at > now()",
        )
        .bind(reason.as_str())
        .execute(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(())
    }

    /// The due delivery whose turn it is, or nothing.
    ///
    /// The tenants take turns, and `after_tenant` had the last one. Inside a tenant new work comes
    /// before archive work. In each of them a capture that a user waits for comes first, then
    /// documents, notes, repositories, archive objects and social posts, and the one that waits
    /// longest comes first in each group.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the rows cannot be read.
    pub async fn next(
        &self,
        after_tenant: &str,
    ) -> Result<Option<DeferredDelivery>, PersistenceError> {
        type Row = (Uuid, String, String, Vec<u8>, bool, i32, bool);
        let row: Option<Row> = sqlx::query_as(
            "select event_id, family, tenant_ref, envelope, reason = 'operator', attempts,
                    failing + case reason when 'failure' then now() - attempted_at
                              else interval '0' end
                        >= make_interval(secs => $2::double precision)
             from knowledge.deferred_deliveries
             where next_attempt_at <= now()
             order by attempts >= $3, tenant_ref <= $1, tenant_ref,
                      work = 'archive', operation_id is null,
                      array_position(array['documents', 'notes_files', 'repository',
                                           'ai_archive', 'social'], family),
                      waiting_since, event_id
             limit 1",
        )
        .bind(after_tenant)
        .bind(GIVE_UP_AFTER.as_secs_f64())
        .bind(TURNS_BEFORE_LAST)
        .fetch_optional(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(row.map(
            |(event_id, family, tenant_ref, envelope, operator, attempts, last_attempt)| {
                DeferredDelivery {
                    event_id,
                    family,
                    tenant_ref,
                    envelope,
                    waited_for_operator: operator,
                    attempts: u32::try_from(attempts).unwrap_or(0),
                    last_attempt,
                }
            },
        ))
    }

    /// Removes a delivery that its handler finished.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the row cannot be deleted.
    pub async fn finish(&self, event_id: Uuid) -> Result<(), PersistenceError> {
        sqlx::query("delete from knowledge.deferred_deliveries where event_id = $1")
            .bind(event_id)
            .execute(self.database.pool())
            .await
            .map_err(PersistenceError::Query)?;
        Ok(())
    }

    /// Records that `event_id` was refused again, and moves every delivery that waits for the same
    /// `reason` with it: the refusal is one of the provider, so the others would get it too. A budget
    /// refusal moves only the same kind of work, because each kind has its own limit. A call above a
    /// whole ceiling and a cut off answer move nothing else, because a smaller one can fit.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the rows cannot be written.
    pub async fn refuse(
        &self,
        event_id: Uuid,
        reason: DeferReason,
        retry: Duration,
    ) -> Result<(), PersistenceError> {
        let mut transaction = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        sqlx::query(
            "update knowledge.deferred_deliveries
             set reason = $2, attempts = attempts + 1, attempted_at = now()
             where event_id = $1",
        )
        .bind(event_id)
        .bind(reason.as_str())
        .execute(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        sqlx::query(
            "update knowledge.deferred_deliveries
             set next_attempt_at =
                 case when reason in ('budget', 'output_truncated')
                      then date_trunc('day', now()) + interval '1 day'
                 else now() + make_interval(secs => $2::double precision) end
             where (event_id = $3 or not $4)
               and reason = $1
               and (reason <> 'budget'
                    or work = (select work from knowledge.deferred_deliveries
                               where event_id = $3))",
        )
        .bind(reason.as_str())
        .bind(retry.as_secs_f64())
        .bind(event_id)
        .bind(matches!(
            reason,
            DeferReason::Ceiling | DeferReason::OutputTruncated
        ))
        .execute(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        transaction.commit().await.map_err(PersistenceError::Query)
    }

    /// Records that `event_id` failed for another reason than a refusal. It alone is tried again
    /// after `retry`. The time since the last attempt counts when that attempt failed this way too.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the row cannot be written.
    pub async fn fail(&self, event_id: Uuid, retry: Duration) -> Result<(), PersistenceError> {
        sqlx::query(
            "update knowledge.deferred_deliveries
             set failing = failing + case reason when 'failure' then now() - attempted_at
                                     else interval '0' end,
                 reason = 'failure', attempts = attempts + 1, attempted_at = now(),
                 next_attempt_at = now() + make_interval(secs => $2::double precision)
             where event_id = $1",
        )
        .bind(event_id)
        .bind(retry.as_secs_f64())
        .execute(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(())
    }

    /// Removes the other deliveries of a source because `newest` is its current one, with the
    /// snapshots that they left in the inbox. Nothing analyses them any more. One that a user waits
    /// for stays, because it ends the operation of that user.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the rows cannot be deleted.
    pub async fn replace(
        &self,
        family: &str,
        tenant_ref: &str,
        source_id: &str,
        newest: Uuid,
    ) -> Result<(), PersistenceError> {
        sqlx::query(
            "with gone as (
                 delete from knowledge.deferred_deliveries
                 where family = $1 and tenant_ref = $2 and source_id = $3 and event_id <> $4
                   and operation_id is null
                 returning event_id
             )
             delete from knowledge.source_analysis_inbox i using gone
             where i.event_id = gone.event_id
               and not exists (select 1 from knowledge.source_analysis_heads h
                               where h.inbox_event_id = i.event_id)",
        )
        .bind(family)
        .bind(tenant_ref)
        .bind(source_id)
        .bind(newest)
        .execute(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(())
    }

    /// The envelopes of the other deliveries of `family` that wait for the same source.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the rows cannot be read.
    pub async fn others_of_source(
        &self,
        family: &str,
        tenant_ref: &str,
        source_id: &str,
        event_id: Uuid,
    ) -> Result<Vec<(Uuid, Vec<u8>)>, PersistenceError> {
        sqlx::query_as(
            "select event_id, envelope from knowledge.deferred_deliveries
             where family = $1 and tenant_ref = $2 and source_id = $3 and event_id <> $4",
        )
        .bind(family)
        .bind(tenant_ref)
        .bind(source_id)
        .bind(event_id)
        .fetch_all(self.database.pool())
        .await
        .map_err(PersistenceError::Query)
    }

    /// The source and the archive that the inbox recorded for a social or an archive delivery.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the row cannot be read.
    pub async fn inbox_source(
        &self,
        event_id: Uuid,
    ) -> Result<Option<(String, Option<String>)>, PersistenceError> {
        sqlx::query_as(
            "select source_id, archive_id from knowledge.source_analysis_inbox where event_id = $1",
        )
        .bind(event_id)
        .fetch_optional(self.database.pool())
        .await
        .map_err(PersistenceError::Query)
    }

    /// The document id under which the content of a document is registered, which can be the one of
    /// an earlier capture.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the row cannot be read.
    pub async fn document_source(
        &self,
        tenant_ref: &str,
        content_digest_hex: &str,
    ) -> Result<Option<String>, PersistenceError> {
        sqlx::query_scalar(
            "select source_document_id from knowledge.source_refs
             where tenant_ref = $1 and owner_context = 'ratatoskr-extractor'
               and content_digest_hex = $2",
        )
        .bind(tenant_ref)
        .bind(content_digest_hex)
        .fetch_optional(self.database.pool())
        .await
        .map_err(PersistenceError::Query)
    }

    /// Counts the waiting deliveries.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the rows cannot be read.
    pub async fn stats(&self) -> Result<DeferredStats, PersistenceError> {
        let (waiting, oldest_seconds) = sqlx::query_as(
            "select count(*),
                    coalesce(extract(epoch from now() - min(waiting_since)), 0)::bigint
             from knowledge.deferred_deliveries",
        )
        .fetch_one(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(DeferredStats {
            waiting,
            oldest_seconds,
        })
    }
}
