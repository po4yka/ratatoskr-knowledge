//! Intake of the six ingest durables (XR-021 CONTRACTS.md S02, S04 and S09; the two notes durables
//! are changeset OBS-023).
//!
//! `ratatoskr-service-runtime` reads each Edge-provisioned durable, reports progress on a slow
//! message and restarts a consumer that stops. This module names the durables and turns the outcome
//! of a handler into the answer to the bus.

use std::sync::Arc;
use std::time::Duration;

use ratatoskr_knowledge::{
    BlobStore, Config, Database, GithubReadmeClient, GithubReadmeClientSettings, IngestConfig,
    LlmProvider,
};
use ratatoskr_service_runtime::{Backoff, ConsumerSpec, Disposition, Incoming, Processor};
use tokio::sync::Mutex;

use crate::Metrics;
use crate::ingest_handlers::Outcome;
use crate::workers::{BusWorkers, WorkerSetupError};

/// The one events stream every ingest durable belongs to.
pub const EVENTS_STREAM: &str = "ratatoskr_events";

/// The delivery on which the repository family settles a failed fact instead of retrying a plain
/// transient fault.
///
/// Only the repository family has a delivery budget: its terminal delivery ends in a
/// `knowledge.repository_analysis.failed.v1` fact that the requester waits for. The budget covers
/// plain transient faults only (a transient provider failure, a timeout, a held run, an invalid
/// response, an unavailable README). A rejected credential, an empty balance, a withdrawn model
/// and a spend-budget refusal are redelivered without a budget, like every other family, which is
/// redelivered until it succeeds or turns out never to be able to (XR-021 CONTRACTS.md R4-05 and
/// R6-01).
pub const TERMINAL_DELIVERY: u32 = 5;

/// One of the six ingest durables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestFamily {
    /// Extracted documents.
    Documents,
    /// Social source captures, updates and removals.
    Social,
    /// AI archive lifecycle facts and tombstones.
    AiArchive,
    /// Repository analysis requests.
    Repository,
    /// Note file changes of connected vaults.
    NotesFiles,
    /// Vault connection lifecycle facts.
    NotesVaults,
}

impl IngestFamily {
    /// The six families, in durable-table order.
    pub const ALL: [Self; 6] = [
        Self::Documents,
        Self::Social,
        Self::AiArchive,
        Self::Repository,
        Self::NotesFiles,
        Self::NotesVaults,
    ];

    /// The Edge-provisioned durable name.
    #[must_use]
    pub const fn durable(self) -> &'static str {
        match self {
            Self::Documents => "ratatoskr_knowledge_documents",
            Self::Social => "ratatoskr_knowledge_social_sources",
            Self::AiArchive => "ratatoskr_knowledge_ai_archive",
            Self::Repository => "ratatoskr_knowledge_repository_requests",
            Self::NotesFiles => "ratatoskr_knowledge_notes_files",
            Self::NotesVaults => "ratatoskr_knowledge_notes_vaults",
        }
    }

    /// The durable's filter subject.
    #[must_use]
    pub const fn filter(self) -> &'static str {
        match self {
            Self::Documents => "evt.content.document.extracted.v1",
            Self::Social => "evt.social.source.>",
            Self::AiArchive => "evt.ai_archive.>",
            Self::Repository => "evt.knowledge.repository_analysis.requested.v1",
            Self::NotesFiles => "evt.notes.file.changed.v1",
            Self::NotesVaults => "evt.notes.vault.>",
        }
    }

    /// The family spelling logged beside a rejected or redelivered delivery.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Documents => "documents",
            Self::Social => "social",
            Self::AiArchive => "ai_archive",
            Self::Repository => "repository",
            Self::NotesFiles => "notes_files",
            Self::NotesVaults => "notes_vaults",
        }
    }
}

/// The durable of `family` as Edge provisions it: explicit acknowledgement and no delivery limit.
pub(crate) fn ingest_consumer(
    family: IngestFamily,
    config: &IngestConfig,
    redelivery: Backoff,
) -> ConsumerSpec {
    ConsumerSpec::new(
        EVENTS_STREAM,
        family.durable(),
        [family.filter()],
        Duration::from_secs(config.ack_wait_seconds),
    )
    .redelivery(redelivery)
}

/// Everything the handlers need, shared by the six consumers.
#[derive(Debug)]
pub(crate) struct IngestContext<P> {
    pub(crate) config: Config,
    pub(crate) database: Database,
    pub(crate) blobs: BlobStore,
    pub(crate) provider: Arc<P>,
    pub(crate) readme: GithubReadmeClient,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) ack_rearm_after: Duration,
    pub(crate) deferred_retry: Backoff,
    pub(crate) deferred_poll: Duration,
    /// One handler of a family runs at a time, from the bus or from the waiting deliveries. The
    /// order guards of the families were made for a durable that is consumed serially.
    turns: [Mutex<()>; IngestFamily::ALL.len()],
}

impl<P: LlmProvider> IngestContext<P> {
    pub(crate) fn new(workers: &BusWorkers, provider: Arc<P>) -> Result<Self, WorkerSetupError> {
        Ok(Self {
            readme: readme_client(&workers.config)?,
            config: workers.config.clone(),
            database: workers.database.clone(),
            blobs: workers.blobs.clone(),
            provider,
            metrics: Arc::clone(&workers.metrics),
            ack_rearm_after: workers.ack_rearm_after,
            deferred_retry: workers.deferred_retry,
            deferred_poll: workers.deferred_poll,
            turns: Default::default(),
        })
    }

    pub(crate) async fn handle(
        &self,
        family: IngestFamily,
        bytes: &[u8],
        delivered: u32,
    ) -> Outcome {
        let _turn = match self.turns.get(family as usize) {
            Some(turn) => Some(turn.lock().await),
            None => None,
        };
        match family {
            IngestFamily::Documents => self.documents(bytes).await,
            IngestFamily::Social => self.social(bytes).await,
            IngestFamily::AiArchive => self.ai_archive(bytes).await,
            IngestFamily::Repository => self.repository(bytes, delivered).await,
            IngestFamily::NotesFiles => self.notes_files(bytes).await,
            IngestFamily::NotesVaults => self.notes_vaults(bytes).await,
        }
    }

    /// Maps a handler outcome to the answer to the bus and makes a redelivery visible.
    ///
    /// A redelivery is counted on the operator plane, and from the second delivery on it is logged
    /// with the family, the class and the delivery count, never content (XR-021 CONTRACTS.md
    /// R4-05 rule 3). The runtime logs a rejection with its class.
    fn disposition(&self, family: IngestFamily, outcome: &Outcome, delivered: u32) -> Disposition {
        match *outcome {
            // `process` stores a waiting delivery and answers with what became of that.
            Outcome::Done | Outcome::Wait(_) => Disposition::Done,
            Outcome::Reject(class) => Disposition::Reject(class),
            Outcome::Retry(class) => {
                self.metrics.record_ingest_redelivery();
                if delivered >= 2 {
                    tracing::warn!(
                        family = family.label(),
                        class,
                        delivered,
                        "ingest delivery failed and will be redelivered"
                    );
                } else {
                    tracing::debug!(
                        family = family.label(),
                        class,
                        delivered,
                        "ingest delivery failed and will be redelivered"
                    );
                }
                Disposition::Retry
            }
        }
    }
}

fn readme_client(config: &Config) -> Result<GithubReadmeClient, WorkerSetupError> {
    let secret = config
        .ingest
        .github_readme_service_secret
        .clone()
        .ok_or(WorkerSetupError::Readme)?;
    let deadline = Duration::from_millis(config.limits.provider_timeout_ms)
        .min(crate::channel_recap::FLEET_REQUEST_DEADLINE);
    GithubReadmeClient::new(GithubReadmeClientSettings {
        base_url: config.ingest.github_readme_base_url.clone(),
        service_secret: secret,
        connect_timeout: deadline.min(Duration::from_secs(5)),
        request_deadline: deadline,
    })
    .map_err(|_| WorkerSetupError::Readme)
}

/// Processes the deliveries of one family.
///
/// The handlers are idempotent by the identity in the payload and call a model, so they run outside
/// a transaction and not behind the inbox of the runtime crate.
#[derive(Debug)]
pub(crate) struct FamilyProcessor<P> {
    context: Arc<IngestContext<P>>,
    family: IngestFamily,
}

impl<P> FamilyProcessor<P> {
    pub(crate) const fn new(context: Arc<IngestContext<P>>, family: IngestFamily) -> Self {
        Self { context, family }
    }
}

impl<P: LlmProvider + 'static> Processor for FamilyProcessor<P> {
    async fn process(&self, message: &Incoming) -> Disposition {
        let delivered = message.delivered;
        // Boxed: the pipeline future is large.
        let work = Box::pin(
            self.context
                .handle(self.family, &message.payload, delivered),
        );
        let mut outcome = work.await;
        if let Outcome::Wait(reason) = outcome {
            // The row is committed before the message is acknowledged. A crash between the two
            // brings the message back, and the second store changes nothing.
            outcome = self
                .context
                .defer(self.family, &message.payload, reason)
                .await;
        }
        self.context.disposition(self.family, &outcome, delivered)
    }
}
