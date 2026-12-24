//! One fact that the bus can never take does not hold back the others.

use ratatoskr_identifiers::EntityRef;
use ratatoskr_knowledge::{EventOutbox, OutboxFact, OutboxSubject};

use crate::fixtures::{OWNER, routed};
use crate::harness::{BROKER, Harness};
use crate::ingest_support::{TestResult, eventually};

fn fact(key: &str, padding: usize) -> Result<OutboxFact, Box<dyn std::error::Error>> {
    Ok(OutboxFact {
        subject: OutboxSubject::AnalysisCompleted,
        tenant: OWNER.parse()?,
        aggregate_id: EntityRef::parse("social_source:018f0000-0000-7000-8000-000000000201")?,
        correlation_id: EntityRef::parse("operation:018f0000-0000-7000-8000-000000000b01")?,
        causation_id: None,
        payload: serde_json::json!({"padding": "x".repeat(padding)}),
        dedupe_key: key.to_owned(),
    })
}

#[tokio::test]
async fn a_fact_that_the_bus_cannot_take_does_not_hold_back_the_next_one() -> TestResult {
    let _serial = BROKER.lock().await;
    let harness = Harness::start().await?;
    let outbox = EventOutbox::new(&harness.database.database);
    outbox.enqueue(&fact("too-large", 9 * 1_048_576)?).await?;
    outbox.enqueue(&fact("ordinary", 1)?).await?;
    let worker = harness.spawn(routed(&[]));
    eventually("the second fact reaches the bus", || async {
        Ok(harness
            .facts_on("evt.knowledge.analysis.completed.v1")
            .await?
            .len()
            == 1)
    })
    .await?;
    worker.stop().await?;
    // The outbox is read at the start and then every 30 seconds.
    let worker = harness.spawn(routed(&[]));
    eventually("the gauge counts the fact that is given up", || async {
        Ok(harness
            .metrics
            .render()
            .contains("\nratatoskr_knowledge_outbox_undeliverable 1\n"))
    })
    .await?;
    worker.stop().await?;
    harness.database.cleanup().await?;
    Ok(())
}
