//! The worker that finishes the deliveries which wait for a spend budget or an operator.
//!
//! It gives the stored envelope to the handler that the bus would have called, so an outcome event,
//! a report, a notification, a cancel and a deletion work as for any other delivery.

use std::sync::Arc;

use ratatoskr_document_contracts::ContentDocumentExtracted;
use ratatoskr_event_envelope::EventEnvelope;
use ratatoskr_github_contracts::RepositoryAnalysisRequested;
use ratatoskr_knowledge::{
    AnalysisWork, DeferReason, DeferredDeliveries, DeferredDelivery, LlmProvider,
    NewDeferredDelivery, PersistenceError, RepositoryAnalysisConsumer,
};
use ratatoskr_notes_contracts::FileChanged;
use ratatoskr_service_runtime::{BoxError, Supervisor};
use uuid::Uuid;

use crate::ingest::{IngestContext, IngestFamily, TERMINAL_DELIVERY};
use crate::ingest_handlers::{Outcome, social_post};

/// The class of a delivery whose waiting state could not be read or written.
const DEFERRAL: &str = "deferral";

/// Finishes the waiting deliveries, one at a time, until the shutdown.
///
/// Its component is always ready: a delivery that waits is no fault of the process, and the gauges
/// show it.
pub(crate) fn finish_deferred<P: LlmProvider + 'static>(
    workers: &mut Supervisor,
    context: Arc<IngestContext<P>>,
) {
    workers.spawn("deferred_deliveries", move |attempt| {
        let context = Arc::clone(&context);
        async move {
            attempt.component.ready();
            let mut worker = DeferredWorker::start(&context).await?;
            // The shutdown is seen between two deliveries, so one that runs is finished.
            while !attempt.shutdown.is_cancelled() {
                if !worker.step().await? {
                    let pause = tokio::time::sleep(context.deferred_poll);
                    attempt.shutdown.run_until_cancelled(pause).await;
                }
            }
            Ok::<(), BoxError>(())
        }
    });
}

/// The state between two waiting deliveries. A restart may lose it.
struct DeferredWorker<'a, P> {
    context: &'a IngestContext<P>,
    /// The tenant that had the last turn.
    last_tenant: String,
    /// The operator refusals in a row.
    refusals: u32,
}

impl<'a, P: LlmProvider> DeferredWorker<'a, P> {
    /// Makes every refused delivery due: the operator may have raised a ceiling or the output bound,
    /// or changed the credential, before the start. The first refusal moves them all away again.
    async fn start(context: &'a IngestContext<P>) -> Result<Self, PersistenceError> {
        let deferred = DeferredDeliveries::new(&context.database);
        deferred.release(DeferReason::Budget).await?;
        deferred.release(DeferReason::Operator).await?;
        deferred.release(DeferReason::OutputTruncated).await?;
        Ok(Self {
            context,
            last_tenant: String::new(),
            refusals: 0,
        })
    }

    /// Finishes one due delivery, and returns whether there was one.
    async fn step(&mut self) -> Result<bool, PersistenceError> {
        let deferred = DeferredDeliveries::new(&self.context.database);
        self.context.metrics.set_deferred(deferred.stats().await?);
        let Some(delivery) = deferred.next(&self.last_tenant).await? else {
            return Ok(false);
        };
        self.last_tenant.clone_from(&delivery.tenant_ref);
        let outcome = self.handle(&delivery).await;
        let retry = self.context.deferred_retry;
        match outcome {
            Outcome::Wait(reason) => {
                self.refusals = if reason == DeferReason::Operator {
                    self.refusals.saturating_add(1)
                } else {
                    0
                };
                let delay = retry.delay(self.refusals);
                deferred.refuse(delivery.event_id, reason, delay).await?;
            }
            Outcome::Retry(class) if !delivery.last_attempt => {
                tracing::warn!(
                    family = delivery.family,
                    class,
                    attempts = delivery.attempts,
                    "waiting delivery failed and will be tried again"
                );
                let delay = retry.delay(delivery.attempts.saturating_add(1));
                deferred.fail(delivery.event_id, delay).await?;
            }
            Outcome::Done | Outcome::Reject(_) | Outcome::Retry(_) => {
                if let Outcome::Reject(class) | Outcome::Retry(class) = outcome {
                    tracing::warn!(
                        family = delivery.family,
                        class,
                        "waiting delivery was given up"
                    );
                }
                deferred.finish(delivery.event_id).await?;
                // The provider answers again, so the others follow at once.
                if delivery.waited_for_operator {
                    self.refusals = 0;
                    deferred.release(DeferReason::Operator).await?;
                }
            }
        }
        Ok(true)
    }

    async fn handle(&self, delivery: &DeferredDelivery) -> Outcome {
        let family = IngestFamily::ALL
            .into_iter()
            .find(|family| family.label() == delivery.family);
        let Some(family) = family else {
            return Outcome::Reject("family");
        };
        // Only the repository family settles a failure, and it does so at this delivery.
        let delivered = if delivery.last_attempt {
            TERMINAL_DELIVERY
        } else {
            1
        };
        // Boxed: the pipeline future is large.
        Box::pin(self.context.handle(family, &delivery.envelope, delivered)).await
    }
}

/// The source of a delivery as a deletion names it, with its archive.
struct WaitingSource {
    tenant: String,
    source_id: String,
    archive_id: Option<String>,
    /// The operation that the capture handed over.
    operation_id: Option<Uuid>,
}

impl<P: LlmProvider> IngestContext<P> {
    /// Stores a refused delivery of the bus. `Done` says that the message can be acknowledged.
    pub(crate) async fn defer(
        &self,
        family: IngestFamily,
        bytes: &[u8],
        reason: DeferReason,
    ) -> Outcome {
        let Ok(envelope) = EventEnvelope::from_json(bytes) else {
            return Outcome::Reject("undecodable");
        };
        let source = match self.waiting_source(family, &envelope).await {
            Ok(source) => source,
            Err(outcome) => return outcome,
        };
        let delivery = NewDeferredDelivery {
            event_id: envelope.event_id.0,
            family: family.label(),
            tenant_ref: &source.tenant,
            source_id: &source.source_id,
            archive_id: source.archive_id.as_deref(),
            operation_id: source.operation_id,
            work: AnalysisWork::of(&envelope),
            envelope: bytes,
        };
        let stored = DeferredDeliveries::new(&self.database)
            .store(&delivery, reason, self.deferred_retry.delay(1))
            .await;
        match stored {
            Ok(()) => {
                tracing::info!(
                    family = family.label(),
                    class = reason.as_str(),
                    "ingest delivery waits in the database"
                );
                Outcome::Done
            }
            // The user removed the source meanwhile, and its text must not wait here.
            Err(PersistenceError::SourceRemoved) => Outcome::Done,
            Err(_) => Outcome::Retry(DEFERRAL),
        }
    }

    async fn waiting_source(
        &self,
        family: IngestFamily,
        envelope: &EventEnvelope,
    ) -> Result<WaitingSource, Outcome> {
        let tenant = envelope
            .tenant_id
            .ok_or(Outcome::Reject("tenant"))?
            .to_string();
        let payload = |_| Outcome::Reject("payload");
        let failed = |_: PersistenceError| Outcome::Retry(DEFERRAL);
        let deferred = DeferredDeliveries::new(&self.database);
        let mut operation = None;
        let (source_id, archive_id) = match family {
            IngestFamily::Documents => {
                let extracted = envelope
                    .payload_as::<ContentDocumentExtracted>()
                    .map_err(payload)?;
                operation = extracted.operation_id;
                let document = &extracted.document;
                let registered = deferred
                    .document_source(&tenant, document.content_digest.hex.as_str())
                    .await
                    .map_err(failed)?;
                let id = registered.unwrap_or_else(|| document.document_id.to_string());
                (id, None)
            }
            IngestFamily::Social | IngestFamily::AiArchive => {
                operation = social_post(envelope)
                    .map_err(payload)?
                    .and_then(|(_, operation)| operation);
                deferred
                    .inbox_source(envelope.event_id.0)
                    .await
                    .map_err(failed)?
                    // A deletion of the source took the delivery away while it was analysed. The
                    // next delivery is handled as one that comes after the deletion.
                    .ok_or(Outcome::Retry(DEFERRAL))?
            }
            IngestFamily::Repository => {
                let request = envelope
                    .payload_as::<RepositoryAnalysisRequested>()
                    .map_err(payload)?;
                (request.repository_id.to_string(), None)
            }
            IngestFamily::NotesFiles | IngestFamily::NotesVaults => {
                let change = envelope.payload_as::<FileChanged>().map_err(payload)?;
                (change.file_id.0.to_string(), None)
            }
        };
        Ok(WaitingSource {
            tenant,
            source_id,
            archive_id,
            operation_id: operation.map(|operation| operation.0),
        })
    }

    /// Removes the older deliveries of the source of `envelope`, which is the current one. They
    /// hold its full text, and nothing analyses them any more.
    pub(crate) async fn replace_waiting(
        &self,
        family: IngestFamily,
        envelope: &EventEnvelope,
    ) -> Result<(), Outcome> {
        let source = self.waiting_source(family, envelope).await?;
        DeferredDeliveries::new(&self.database)
            .replace(
                family.label(),
                &source.tenant,
                &source.source_id,
                envelope.event_id.0,
            )
            .await
            .map_err(|_| Outcome::Retry(DEFERRAL))
    }

    /// Settles the older waiting requests for the repository of `request`. The requester keeps a
    /// request open until it gets a terminal fact, so a silent removal would leave it open for good.
    pub(crate) async fn settle_replaced_requests(
        &self,
        envelope: &EventEnvelope,
        request: &RepositoryAnalysisRequested,
    ) -> Result<(), Outcome> {
        let deferred = DeferredDeliveries::new(&self.database);
        let failed = |_: PersistenceError| Outcome::Retry(DEFERRAL);
        let others = deferred
            .others_of_source(
                IngestFamily::Repository.label(),
                &request.owner.to_string(),
                &request.repository_id.to_string(),
                envelope.event_id.0,
            )
            .await
            .map_err(failed)?;
        for (event_id, bytes) in others {
            let waiting = EventEnvelope::from_json(&bytes)
                .ok()
                .and_then(|other| other.payload_as::<RepositoryAnalysisRequested>().ok());
            // The identity of a request is ordered by time.
            let Some(older) = waiting.filter(|other| other.request_id < request.request_id) else {
                continue;
            };
            RepositoryAnalysisConsumer::new(&self.database)
                .replace_waiting(&older, event_id)
                .await
                .map_err(|_| Outcome::Retry("repository_settlement"))?;
        }
        Ok(())
    }
}
