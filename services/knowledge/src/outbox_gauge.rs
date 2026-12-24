//! The operator gauge of the outbox: how many facts the relay gave up.

use std::sync::Arc;
use std::time::Duration;

use ratatoskr_service_runtime::{BoxError, Outbox, Supervisor};
use sqlx::PgPool;

use crate::Metrics;

/// The wait between two reads of the outbox.
const INTERVAL: Duration = Duration::from_secs(30);

/// Reads the outbox into the metrics until the shutdown.
///
/// Its component is always ready: a fact that was given up needs an operator, and a restart of the
/// service does not repair it. A failed read keeps the last value and is tried again.
pub(crate) fn watch_outbox(
    workers: &mut Supervisor,
    pool: PgPool,
    outbox: Outbox,
    metrics: Arc<Metrics>,
) {
    workers.spawn("outbox_gauge", move |attempt| {
        let (pool, outbox, metrics) = (pool.clone(), outbox.clone(), Arc::clone(&metrics));
        async move {
            attempt.component.ready();
            let work = async {
                loop {
                    let mut connection = pool.acquire().await?;
                    let stats = outbox.stats(&mut connection).await?;
                    drop(connection);
                    metrics.set_outbox_undeliverable(stats.undeliverable);
                    tokio::time::sleep(INTERVAL).await;
                }
            };
            attempt
                .shutdown
                .run_until_cancelled(work)
                .await
                .unwrap_or(Ok::<(), BoxError>(()))
        }
    });
}
