//! The guard of a source that the user removed from the library.
//!
//! The owner services do not know of the removal and go on to state their sources: a repeated
//! delivery, a synchronization, an import or a changed file. Each way in asks here, in the transaction
//! that stores what came in, and under the lock that the removal takes too. So a fact is either there
//! before the removal, which deletes it, or it finds the guard.

use sqlx::{Postgres, Transaction};

use crate::search::lock_source;

/// Locks the source until the transaction ends, and says whether it may come in.
///
/// `sent` is the instant of a fact that the user asked for. One that is later than the removal lifts
/// the guard, because the user wants the source again. Any other fact leaves it.
///
/// # Errors
///
/// Returns the underlying [`sqlx::Error`] when the guard cannot be read or written.
pub(crate) async fn admits(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_ref: &str,
    source_id: &str,
    sent: Option<jiff::Timestamp>,
) -> Result<bool, sqlx::Error> {
    lock_source(transaction, tenant_ref, source_id).await?;
    if let Some(sent) = sent {
        sqlx::query(
            "update knowledge.removed_sources set brought_back_at = now()
             where tenant_ref = $1 and source_id = $2 and brought_back_at is null
               and removed_at < $3::timestamptz",
        )
        .bind(tenant_ref)
        .bind(source_id)
        .bind(sent.to_string())
        .execute(&mut **transaction)
        .await?;
    }
    sqlx::query_scalar(
        "select not exists (select 1 from knowledge.removed_sources
                            where tenant_ref = $1 and source_id = $2 and brought_back_at is null)",
    )
    .bind(tenant_ref)
    .bind(source_id)
    .fetch_one(&mut **transaction)
    .await
}
