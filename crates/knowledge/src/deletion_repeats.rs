//! The end of the repeats that are open when their source is deleted.

use ratatoskr_identifiers::OperationId;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::capture_operation::{
    CaptureEnd, CaptureOperation, CaptureOperations, RepeatFailure, ReportCause,
};
use crate::{EventOutboxError, PersistenceError};

/// Reports every open repeat of the revisions as ended, because the source is removed.
///
/// The user waits for the operation of the repeat, and the rows that could end it later are about to go.
///
/// # Errors
///
/// [`EventOutboxError`] when a report cannot be written. The deletion must then not commit.
pub(crate) async fn end_repeats(
    transaction: &mut Transaction<'_, Postgres>,
    source_ref_ids: &[Uuid],
) -> Result<(), EventOutboxError> {
    let open: Vec<(Uuid, String)> = sqlx::query_as(
        "select operation_id, tenant_ref from knowledge.reanalysis_requests
         where source_ref_id = any($1) and ended_at is null
         order by operation_id",
    )
    .bind(source_ref_ids)
    .fetch_all(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    for (operation_id, tenant_ref) in open {
        let operation = CaptureOperation {
            operation_id: OperationId(operation_id),
            tenant: tenant_ref
                .parse()
                .map_err(|_| EventOutboxError::InvalidFact)?,
        };
        let cause = ReportCause::of_repeat(&operation)?;
        let end = CaptureEnd::NotRepeated(RepeatFailure::SourceRemoved);
        CaptureOperations::report_in(transaction, &operation, end, &cause).await?;
    }
    Ok(())
}
