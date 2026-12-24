//! A disposable database, blob root and the shared broker, plus a running ingest worker.

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream;
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, PullConsumer, pull};
use futures_util::StreamExt as _;
use ratatoskr_event_envelope::EventEnvelope;
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{BlobStore, Config, DELETION_ACK_REARM_AFTER, LlmProvider, RateLimiter};
use ratatoskr_knowledge_service::{
    BusWorkers, EVENTS_STREAM, IngestFamily, Lifecycle, Metrics, REDELIVERY, WorkersHandle,
};
use ratatoskr_service_runtime::Backoff;
use tokio_util::sync::CancellationToken;

use crate::ingest_support::{
    PLATFORM_ACK_WAIT, TestResult, config, eventually, provision, provision_with_ack_wait,
};

/// A redelivery schedule that fits eight deliveries of one message inside the polling deadline.
pub(crate) const FAST_REDELIVERY: Backoff =
    Backoff::new(Duration::from_millis(20), Duration::from_millis(100));

/// One broker, one test at a time: the stream and the durables are shared by name.
pub(crate) static BROKER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn nats_url() -> String {
    std::env::var("KNOWLEDGE_TEST_NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:14223".to_owned())
}

pub(crate) struct Harness {
    pub(crate) database: TestDatabase,
    blobs: BlobStore,
    root: TemporaryBlobRoot,
    context: jetstream::Context,
    url: String,
    ack_wait: Duration,
    /// The operator counters the ingest worker records on.
    pub(crate) metrics: Arc<Metrics>,
    schedule: Backoff,
    ack_rearm_after: Duration,
}

impl Harness {
    pub(crate) async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        Self::start_with_ack_wait(PLATFORM_ACK_WAIT).await
    }

    /// Starts with [`FAST_REDELIVERY`], for a test that waits for several deliveries of a message.
    pub(crate) async fn start_fast() -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self::start().await?.with_schedule(FAST_REDELIVERY))
    }

    /// Starts with every durable's ack wait set to `ack_wait`, and a worker configuration that
    /// states the same value.
    pub(crate) async fn start_with_ack_wait(
        ack_wait: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let url = nats_url();
        let context = provision_with_ack_wait(&url, ack_wait).await?;
        Self::around(url, context, ack_wait).await
    }

    /// Starts with the events stream's duplicate window set to `window`, so a message published
    /// again under one `Nats-Msg-Id` after the window is stored again.
    pub(crate) async fn start_with_duplicate_window(
        window: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let url = nats_url();
        let context = provision(&url, PLATFORM_ACK_WAIT, window).await?;
        Self::around(url, context, PLATFORM_ACK_WAIT).await
    }

    async fn around(
        url: String,
        context: jetstream::Context,
        ack_wait: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let root = TemporaryBlobRoot::create().await?;
        Ok(Self {
            database: TestDatabase::create().await?,
            blobs: BlobStore::new(root.path(), 1_048_576),
            root,
            context,
            url,
            ack_wait,
            metrics: Arc::new(Metrics::new()),
            schedule: REDELIVERY,
            ack_rearm_after: DELETION_ACK_REARM_AFTER,
        })
    }

    /// Redelivers on `schedule` instead of the production one, so a test can see eight deliveries
    /// of one message inside its deadline.
    pub(crate) const fn with_schedule(mut self, schedule: Backoff) -> Self {
        self.schedule = schedule;
        self
    }

    /// Produces a published deletion acknowledgement again after `window` instead of a minute.
    pub(crate) const fn with_ack_rearm_after(mut self, window: Duration) -> Self {
        self.ack_rearm_after = window;
        self
    }

    /// The broker context the harness provisioned and publishes through.
    pub(crate) fn context(&self) -> &jetstream::Context {
        &self.context
    }

    /// The directory the worker's blob store writes under.
    pub(crate) fn blob_root(&self) -> &std::path::Path {
        self.root.path()
    }

    /// The worker configuration for this broker, for a test that adjusts it before spawning.
    pub(crate) fn config(&self) -> Config {
        let mut config = config(&self.url);
        config.ingest.ack_wait_seconds = self.ack_wait.as_secs();
        config
    }

    pub(crate) fn spawn<P: LlmProvider + 'static>(&self, provider: Arc<P>) -> Worker {
        self.spawn_with(self.config(), provider)
    }

    pub(crate) fn spawn_with<P: LlmProvider + 'static>(
        &self,
        config: Config,
        provider: Arc<P>,
    ) -> Worker {
        self.spawn_with_lifecycle(config, provider, Lifecycle::starting_with_workers())
    }

    /// Spawns the ingest worker into a lifecycle the test reads.
    #[allow(
        clippy::expect_used,
        reason = "a test configuration that builds no worker is a broken test"
    )]
    pub(crate) fn spawn_with_lifecycle<P: LlmProvider + 'static>(
        &self,
        config: Config,
        provider: Arc<P>,
        lifecycle: Lifecycle,
    ) -> Worker {
        let mut workers = BusWorkers::new(
            config,
            self.database.database.clone(),
            self.blobs.clone(),
            lifecycle,
            Arc::new(RateLimiter::new(Duration::ZERO)),
            Arc::clone(&self.metrics),
        );
        workers.redelivery = self.schedule;
        workers.ack_rearm_after = self.ack_rearm_after;
        workers.deferred_retry = FAST_REDELIVERY;
        workers.deferred_poll = Duration::from_millis(20);
        let shutdown = CancellationToken::new();
        let handle = workers
            .start_with_provider(shutdown.clone(), provider)
            .expect("the test configuration builds every worker");
        Worker { shutdown, handle }
    }

    pub(crate) async fn publish(
        &self,
        subject: &str,
        event_id: &str,
        bytes: Vec<u8>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("Nats-Msg-Id", event_id);
        self.context
            .publish_with_headers(subject.to_owned(), headers, bytes.into())
            .await?
            .await?;
        Ok(())
    }

    pub(crate) async fn count(&self, sql: &'static str) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar(sql)
            .fetch_one(self.database.database.pool())
            .await
    }

    pub(crate) async fn search_documents(&self) -> Result<i64, sqlx::Error> {
        self.count("select count(*) from knowledge.search_documents")
            .await
    }

    /// Waits until `count` deliveries wait in the database.
    pub(crate) async fn waiting(&self, count: i64) -> TestResult {
        eventually("the deliveries wait in the database", || async {
            Ok(self.rows_in(&["deferred_deliveries"]).await? == count)
        })
        .await
    }

    /// Lets the next budget window start for every delivery that waits for it.
    pub(crate) async fn open_budget_window(&self) -> TestResult {
        sqlx::query(
            "update knowledge.deferred_deliveries set next_attempt_at = now()
             where reason = 'budget'",
        )
        .execute(self.database.database.pool())
        .await?;
        Ok(())
    }

    /// The number of rows across `tables`, each a `knowledge` table name.
    pub(crate) async fn rows_in(&self, tables: &[&'static str]) -> Result<i64, sqlx::Error> {
        let mut total = 0;
        for table in tables {
            // The table name is a `&'static str` chosen by the test.
            let rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "select count(*) from knowledge.{table}"
            )))
            .fetch_one(self.database.database.pool())
            .await?;
            total += rows;
        }
        Ok(total)
    }

    pub(crate) async fn durable(
        &self,
        family: IngestFamily,
    ) -> Result<(usize, u64, u64), Box<dyn std::error::Error>> {
        let mut consumer: PullConsumer = self
            .context
            .get_consumer_from_stream(family.durable(), EVENTS_STREAM)
            .await?;
        let info = consumer.info().await?;
        Ok((
            info.num_ack_pending,
            info.num_pending,
            info.delivered.consumer_sequence,
        ))
    }

    /// Waits until the durable has delivered `deliveries` messages and holds none open.
    pub(crate) async fn settled(&self, family: IngestFamily, deliveries: u64) -> TestResult {
        eventually("the durable settles", || async {
            let (ack_pending, pending, delivered) = self.durable(family).await?;
            Ok(ack_pending == 0 && pending == 0 && delivered == deliveries)
        })
        .await
    }

    /// The Knowledge facts on `subject` that reached the events stream, with their message ids.
    pub(crate) async fn facts_on(
        &self,
        subject: &str,
    ) -> Result<Vec<(EventEnvelope, Option<String>)>, Box<dyn std::error::Error>> {
        let stream = self.context.get_stream(EVENTS_STREAM).await?;
        let consumer = stream
            .create_consumer(pull::Config {
                filter_subject: subject.to_owned(),
                ack_policy: AckPolicy::None,
                deliver_policy: DeliverPolicy::All,
                ..pull::Config::default()
            })
            .await?;
        let mut batch = consumer
            .fetch()
            .max_messages(10)
            .expires(Duration::from_secs(1))
            .messages()
            .await?;
        let mut messages = Vec::new();
        while let Some(message) = batch.next().await {
            let message = message.map_err(|error| error.to_string())?;
            let id = message
                .headers
                .as_ref()
                .and_then(|headers| headers.get("Nats-Msg-Id"))
                .map(|value| value.as_str().to_owned());
            messages.push((EventEnvelope::from_json(&message.payload)?, id));
        }
        Ok(messages)
    }
}

pub(crate) struct Worker {
    shutdown: CancellationToken,
    handle: WorkersHandle,
}

impl Worker {
    /// Ends the worker the way a killed process ends: the in-flight handler is dropped where it
    /// stands, nothing is acknowledged and nothing is drained.
    pub(crate) async fn kill(self) {
        self.handle.abort();
        let _cancelled = self.handle.await;
    }

    pub(crate) async fn stop(self) -> TestResult {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(15), self.handle).await???;
        Ok(())
    }
}
