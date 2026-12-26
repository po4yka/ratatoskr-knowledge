//! Deletion of the questions of a tenant, and of the answers that a deleted source supported.

use uuid::Uuid;

use crate::{DeletionError, DeletionScope};

/// Deletes the questions of a tenant scope. Another scope withdraws every question whose model got a
/// passage of a deleted source, cited or not: the statements, the passages and the raw responses go,
/// and the question of the user stays.
pub(crate) async fn remove_questions(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    scope: &DeletionScope,
    source_ref_ids: &[Uuid],
) -> Result<u64, DeletionError> {
    if let DeletionScope::Tenant { tenant_ref } = scope {
        return sqlx::query("delete from knowledge.questions where tenant_ref = $1")
            .bind(tenant_ref)
            .execute(&mut **transaction)
            .await
            .map(|deleted| deleted.rows_affected())
            .map_err(DeletionError::Query);
    }
    // A worker that stores passages now holds these rows. After the wait its passages are visible,
    // and a later one does not find the source any more.
    sqlx::query(
        "select 1 from knowledge.source_refs where source_ref_id = any($1)
         order by source_ref_id for update",
    )
    .bind(source_ref_ids)
    .execute(&mut **transaction)
    .await
    .map_err(DeletionError::Query)?;
    let withdrawn: Vec<Uuid> = sqlx::query_scalar(
        "update knowledge.questions
         set state = 'withdrawn', statements = null, failure = null, retry_at = null,
             finished_at = coalesce(finished_at, now())
         where question_id in (select question_id from knowledge.question_passages
                               where source_ref_id = any($1))
         returning question_id",
    )
    .bind(source_ref_ids)
    .fetch_all(&mut **transaction)
    .await
    .map_err(DeletionError::Query)?;
    for statement in [
        "delete from knowledge.question_attempts where question_id = any($1)",
        "delete from knowledge.question_passages where question_id = any($1)",
    ] {
        sqlx::query(statement)
            .bind(&withdrawn)
            .execute(&mut **transaction)
            .await
            .map_err(DeletionError::Query)?;
    }
    u64::try_from(withdrawn.len()).map_err(|_| DeletionError::ValueOverflow)
}
