//! The supervised bus workers: the relay of the outbox, the ingest consumers, the consumer of
//! operation cancels and the channel recap consumer, all on one connection (`ratatoskr-service-runtime`).

use std::sync::Arc;
use std::time::Duration;

use ratatoskr_knowledge::{
    BlobStore, Config, DELETION_ACK_REARM_AFTER, Database, LlmProvider, RateLimiter,
    knowledge_outbox,
};
use ratatoskr_service_runtime::{
    Backoff, DrainError, NatsPublisher, Outbox, Relay, RelaySettings, Supervisor, connect_when_up,
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::cancels::{CancelProcessor, cancel_consumer};
use crate::channel_recap::{RecapProcessor, recap_consumer};
use crate::deferral::finish_deferred;
use crate::inbox_cleanup::clean_up_inbox;
use crate::ingest::{FamilyProcessor, IngestContext, IngestFamily, ingest_consumer};
use crate::outbox_gauge::watch_outbox;
use crate::provider_runtime::IngestProvider;
use crate::reanalysis::repeat_analyses;
use crate::{Lifecycle, Metrics, bus};

/// The production redelivery delay: two seconds after the first failure, doubling, at most one
/// minute (XR-021 CONTRACTS.md R2-05). It is no configuration key, so a deployment cannot make a
/// persistent fault run hotter.
pub const REDELIVERY: Backoff = Backoff::new(Duration::from_secs(2), Duration::from_mins(1));

/// The production delay before a delivery that waits for an operator, or that failed for another
/// reason since it waits, is tried again: 5 minutes, doubling, at most one hour.
const DEFERRED_RETRY: Backoff = Backoff::new(Duration::from_mins(5), Duration::from_hours(1));

/// How often the workers look for a waiting delivery and for a repeat that is due.
const DEFERRED_POLL: Duration = Duration::from_secs(5);

/// The workers cannot be built from the configuration. Names the part and nothing of its settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum WorkerSetupError {
    /// The inference provider cannot be built.
    #[error("the inference provider could not be constructed")]
    Provider,
    /// The GitHub README client cannot be built.
    #[error("the GitHub README client could not be constructed")]
    Readme,
    /// The channel digest client cannot be built.
    #[error("the channel digest client could not be constructed")]
    DigestSource,
    /// The outbox has no valid schema name.
    #[error("the outbox could not be constructed")]
    Outbox,
}

/// The running workers. It ends after the shutdown token is cancelled and every worker finished its
/// message, or with an error at the shutdown bound.
pub type WorkersHandle = JoinHandle<Result<(), DrainError>>;

/// What the bus workers need. The enabled sections of the configuration decide which run.
#[derive(Debug)]
pub struct BusWorkers {
    /// The process configuration.
    pub config: Config,
    /// The process-owned database.
    pub database: Database,
    /// The process-owned blob store.
    pub blobs: BlobStore,
    /// The lifecycle whose readiness follows the workers.
    pub lifecycle: Lifecycle,
    /// The process-wide inference limiter, shared by the ingest and the recap worker.
    pub limiter: Arc<RateLimiter>,
    /// The operator counters.
    pub metrics: Arc<Metrics>,
    /// The delay before a failed ingest delivery returns; [`REDELIVERY`] in production.
    pub redelivery: Backoff,
    /// How long a published deletion acknowledgement waits before a repeat of its deletion fact
    /// produces it again; [`DELETION_ACK_REARM_AFTER`] in production.
    pub ack_rearm_after: Duration,
    /// The delay before a waiting delivery is tried again; 5 minutes up to one hour in production.
    pub deferred_retry: Backoff,
    /// How often the waiting deliveries and the repeats are looked at; 5 seconds in production.
    pub deferred_poll: Duration,
}

impl BusWorkers {
    /// The workers with the production delays.
    #[must_use]
    pub const fn new(
        config: Config,
        database: Database,
        blobs: BlobStore,
        lifecycle: Lifecycle,
        limiter: Arc<RateLimiter>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            config,
            database,
            blobs,
            lifecycle,
            limiter,
            metrics,
            redelivery: REDELIVERY,
            ack_rearm_after: DELETION_ACK_REARM_AFTER,
            deferred_retry: DEFERRED_RETRY,
            deferred_poll: DEFERRED_POLL,
        }
    }

    /// Starts the enabled workers with the provider that the configuration selects.
    ///
    /// # Errors
    ///
    /// Returns [`WorkerSetupError`] when a worker cannot be built from the configuration. A bus that
    /// is down is no error: the workers wait for it and readiness is false meanwhile.
    pub fn start(self, shutdown: CancellationToken) -> Result<WorkersHandle, WorkerSetupError> {
        let provider = if self.config.ingest.enabled {
            let limiter = Arc::clone(&self.limiter);
            let provider = IngestProvider::from_config(&self.config, &self.database, limiter)
                .map_err(|_| WorkerSetupError::Provider)?;
            Some(Arc::new(provider))
        } else {
            None
        };
        self.start_inner(shutdown, provider)
    }

    /// Starts the enabled workers with `provider` for the ingest families. This is the seam that
    /// the tests use to run the real consumers against a scripted provider.
    ///
    /// # Errors
    ///
    /// As [`Self::start`].
    pub fn start_with_provider<P: LlmProvider + 'static>(
        self,
        shutdown: CancellationToken,
        provider: Arc<P>,
    ) -> Result<WorkersHandle, WorkerSetupError> {
        self.start_inner(shutdown, Some(provider))
    }

    fn start_inner<P: LlmProvider + 'static>(
        self,
        shutdown: CancellationToken,
        provider: Option<Arc<P>>,
    ) -> Result<WorkersHandle, WorkerSetupError> {
        let outbox = knowledge_outbox().map_err(|_| WorkerSetupError::Outbox)?;
        let recap = if self.config.channel_recap.enabled {
            Some(RecapProcessor::new(&self)?)
        } else {
            None
        };
        let ingest = match provider {
            Some(provider) if self.config.ingest.enabled => {
                Some(Arc::new(IngestContext::new(&self, provider)?))
            }
            _ => None,
        };
        Ok(tokio::spawn(self.run(shutdown, outbox, ingest, recap)))
    }

    async fn run<P: LlmProvider + 'static>(
        self,
        shutdown: CancellationToken,
        outbox: Outbox,
        ingest: Option<Arc<IngestContext<P>>>,
        recap: Option<RecapProcessor>,
    ) -> Result<(), DrainError> {
        // The configuration refuses two different buses when both sections are enabled.
        let (endpoint, credentials) = if self.config.ingest.enabled {
            let section = &self.config.ingest;
            (&section.bus_endpoint, &section.bus_credentials_file)
        } else {
            let section = &self.config.channel_recap;
            (&section.bus_endpoint, &section.bus_credentials_file)
        };
        let bound = Duration::from_millis(self.config.limits.shutdown_timeout_ms);
        let mut workers = Supervisor::new(self.lifecycle.workers(), shutdown.clone());
        // Before the bus: the facts of an earlier run are counted while the bus is down.
        watch_outbox(
            &mut workers,
            self.database.pool().clone(),
            outbox.clone(),
            Arc::clone(&self.metrics),
        );
        let bus = self.lifecycle.workers().component("bus");
        let connect = || bus::connect(endpoint, credentials.as_deref());
        let Some(client) = connect_when_up(&bus, &shutdown, connect).await else {
            return workers.drain(bound).await;
        };
        workers.spawn_relay(Relay::new(
            self.database.pool().clone(),
            outbox,
            NatsPublisher::new(client.clone()),
            RelaySettings::default(),
        ));
        if let Some(context) = ingest {
            clean_up_inbox(&mut workers, self.database.clone());
            finish_deferred(&mut workers, Arc::clone(&context));
            repeat_analyses(&mut workers, Arc::clone(&context));
            workers.spawn_consumer(
                client.clone(),
                cancel_consumer(),
                CancelProcessor::new(self.database.clone()),
            );
            for family in IngestFamily::ALL {
                workers.spawn_consumer(
                    client.clone(),
                    ingest_consumer(family, &self.config.ingest, self.redelivery),
                    FamilyProcessor::new(Arc::clone(&context), family),
                );
            }
        }
        if let Some(processor) = recap {
            processor.watch_source(&mut workers);
            let spec = recap_consumer(&self.config.channel_recap);
            workers.spawn_consumer(client, spec, processor);
        }
        shutdown.cancelled().await;
        workers.drain(bound).await
    }
}
