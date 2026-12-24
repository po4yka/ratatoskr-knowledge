//! Deletes the claimed deliveries that nothing needs any more.

use std::time::Duration;

use ratatoskr_knowledge::{Database, SourceInbox};
use ratatoskr_service_runtime::{BoxError, Supervisor};

/// The 7 days for which the streams keep a message, and one more, as in the runtime crate.
const KEEP: Duration = Duration::from_hours(8 * 24);

/// Rows of one table that one statement deletes.
const BATCH: u32 = 1000;

/// The wait after a pass that left no old row.
const INTERVAL: Duration = Duration::from_hours(1);

/// Deletes old deliveries at the start and then once an hour, until the shutdown.
///
/// Its component is always ready: old rows cost space and nothing else. A failed pass is logged by
/// the supervisor and tried again.
pub(crate) fn clean_up_inbox(workers: &mut Supervisor, database: Database) {
    workers.spawn("inbox_cleanup", move |attempt| {
        let database = database.clone();
        async move {
            attempt.component.ready();
            attempt
                .shutdown
                .run_until_cancelled(delete_forever(&database))
                .await
                .unwrap_or(Ok(()))
        }
    });
}

/// Deletes batch after batch, and waits when a pass found nothing.
async fn delete_forever(database: &Database) -> Result<(), BoxError> {
    let inbox = SourceInbox::new(database);
    loop {
        if inbox.delete_old(KEEP, BATCH).await? == 0 {
            tokio::time::sleep(INTERVAL).await;
        }
    }
}
