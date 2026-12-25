//! Durable channel-recap execution behind the recap command durable.

use std::sync::Arc;
use std::time::Duration;

use ratatoskr_channel_digest_contracts::{
    ChannelDigestRecapFailureCode, KnowledgeChannelDigestRecapFailed,
    KnowledgeChannelDigestRecapRequested, OutputLanguage,
};
use ratatoskr_event_envelope::CommandEnvelope;
use ratatoskr_identifiers::WireTimestamp;
use ratatoskr_knowledge::{
    BlobStore, ChannelRecapConfig, ChannelRecapContextError, ChannelRecapContextPolicy,
    ChannelRecapInbox, ChannelRecapOutputLanguage, ChannelRecapPipeline, ChannelRecapProviderMode,
    ChannelRecapRunState, ChannelRecapRunStore, Config, Database, DigestManifestAttemptOutcome,
    DigestSourceClient, DigestSourceClientSettings, LlmProvider, PreparedChannelRecapContext,
    ProviderResponse, ProviderUsage, RateLimiter, ScriptedProvider, VerifiedDigestManifest,
    attempt_digest_manifest, build_channel_recap_provider_request, prepare_channel_recap_context,
};
use ratatoskr_service_runtime::{
    Backoff, ConsumerSpec, Disposition, Incoming, Processor, Supervisor,
};

use crate::Metrics;
use crate::provider_runtime::{ControlledOpenRouter, openrouter_provider};
use crate::workers::{BusWorkers, REDELIVERY, WorkerSetupError};

const PRODUCER: &str = "ratatoskr-channel-digests";

/// The first and the longest wait between two probes of an unreachable digest source.
const SOURCE_RETRY: Backoff = Backoff::new(Duration::from_secs(1), Duration::from_secs(30));

/// The most time for one request to a service of the fleet, which answers faster than a model.
pub(crate) const FLEET_REQUEST_DEADLINE: Duration = Duration::from_secs(30);

/// The wait between two probes of a digest source that answers.
const SOURCE_POLL: Duration = Duration::from_secs(5);

/// Durable recap state could not be read. The command is delivered again.
#[derive(Debug)]
struct Unavailable;

/// The recap durable as Edge provisions it.
pub(crate) fn recap_consumer(config: &ChannelRecapConfig) -> ConsumerSpec {
    ConsumerSpec::new(
        &config.bus_stream,
        &config.bus_durable,
        [&config.bus_subject],
        Duration::from_secs(config.ack_wait_seconds),
    )
    .redelivery(REDELIVERY)
}

/// Processes the recap commands.
#[derive(Debug)]
pub(crate) struct RecapProcessor {
    config: Config,
    database: Database,
    blobs: BlobStore,
    provider: RuntimeProvider,
    source: Arc<DigestSourceClient>,
    metrics: Arc<Metrics>,
}

impl RecapProcessor {
    pub(crate) fn new(workers: &BusWorkers) -> Result<Self, WorkerSetupError> {
        let config = workers.config.clone();
        let timeout = Duration::from_millis(config.limits.provider_timeout_ms);
        Ok(Self {
            provider: runtime_provider(&config, &workers.database, Arc::clone(&workers.limiter))?,
            source: Arc::new(source_client(&config.channel_recap, timeout)?),
            config,
            database: workers.database.clone(),
            blobs: workers.blobs.clone(),
            metrics: Arc::clone(&workers.metrics),
        })
    }

    /// Supervises the probe that keeps the source gauge and logs a change of the source.
    ///
    /// Its component is always ready: the digest source is Knowledge's own dependency for recaps, not
    /// a condition for answering library traffic (XR-021 CONTRACTS.md R3-09).
    pub(crate) fn watch_source(&self, workers: &mut Supervisor) {
        let source = Arc::clone(&self.source);
        let metrics = Arc::clone(&self.metrics);
        workers.spawn("channel_digest_source_probe", move |attempt| {
            let source = Arc::clone(&source);
            let metrics = Arc::clone(&metrics);
            async move {
                attempt.component.ready();
                let work = probe_source(&source, &metrics);
                attempt.shutdown.run_until_cancelled(work).await;
                Ok(())
            }
        });
    }
}

/// Probes the digest source until the caller drops it.
async fn probe_source(source: &DigestSourceClient, metrics: &Metrics) {
    let mut watch = SourceWatch::new();
    loop {
        let reachable = source.probe().await.is_ok();
        tokio::time::sleep(watch.observe(reachable, metrics)).await;
    }
}

impl Processor for RecapProcessor {
    async fn process(&self, message: &Incoming) -> Disposition {
        // A run gives up after its second failed read of the manifest, so a command must not start
        // while the source is down. It waits on the durable instead.
        let disposition = if self.source.probe().await.is_err() {
            Disposition::Retry
        } else {
            let limits = &self.config.limits;
            // Boxed: the recap pipeline future is large.
            Box::pin(process_message(
                &self.database,
                &self.blobs,
                &self.source,
                &self.provider,
                limits.context_characters,
                Duration::from_millis(limits.provider_timeout_ms),
                limits.provider_max_output_tokens,
                &self.config.channel_recap.bus_subject,
                &message.payload,
            ))
            .await
        };
        if disposition == Disposition::Retry {
            self.metrics.record_channel_recap_redelivery();
        }
        disposition
    }
}

/// Whether the digest source answered the last time it was asked.
#[derive(Debug)]
struct SourceWatch {
    failures: u32,
}

impl SourceWatch {
    /// A source is assumed reachable until a probe says otherwise, so a healthy start logs nothing.
    const fn new() -> Self {
        Self { failures: 0 }
    }

    /// Records one probe and returns the wait until the next one: the gauge follows every probe, the
    /// log only a change of state.
    fn observe(&mut self, reachable: bool, metrics: &Metrics) -> Duration {
        metrics.set_channel_recap_source_up(reachable);
        if reachable {
            if self.failures > 0 {
                tracing::info!(
                    class = "source_reachable",
                    "channel recap digest source answers again"
                );
            }
            self.failures = 0;
            return SOURCE_POLL;
        }
        if self.failures == 0 {
            tracing::warn!(
                class = "source_unavailable",
                "channel recap digest source is unreachable; commands wait on the durable"
            );
        }
        self.failures = self.failures.saturating_add(1);
        SOURCE_RETRY.delay(self.failures)
    }
}

fn source_client(
    config: &ChannelRecapConfig,
    provider_timeout: Duration,
) -> Result<DigestSourceClient, WorkerSetupError> {
    let secret = config
        .digest_source_service_secret
        .clone()
        .ok_or(WorkerSetupError::DigestSource)?;
    DigestSourceClient::new(DigestSourceClientSettings {
        base_url: config.digest_source_base_url.clone(),
        service_secret: secret,
        connect_timeout: provider_timeout.min(Duration::from_secs(5)),
        request_deadline: provider_timeout.min(FLEET_REQUEST_DEADLINE),
        response_byte_cap: 1_048_576,
        retry_delay: Duration::from_secs(2),
    })
    .map_err(|_| WorkerSetupError::DigestSource)
}

#[allow(
    clippy::too_many_arguments,
    reason = "bounded message execution inputs"
)]
async fn process_message(
    database: &Database,
    blobs: &BlobStore,
    source: &DigestSourceClient,
    provider: &RuntimeProvider,
    context_characters: usize,
    provider_timeout: Duration,
    max_output_tokens: u32,
    expected_subject: &str,
    bytes: &[u8],
) -> Disposition {
    let Ok(envelope) = CommandEnvelope::from_json(bytes) else {
        return Disposition::Reject("undecodable");
    };
    let expected_type = expected_subject.strip_prefix("cmd.").unwrap_or_default();
    if envelope.command_type.to_wire() != expected_type || envelope.producer.as_str() != PRODUCER {
        return Disposition::Reject("producer");
    }
    let Ok(request) = envelope.payload_as::<KnowledgeChannelDigestRecapRequested>() else {
        return Disposition::Reject("payload");
    };
    if ChannelRecapInbox::new(database)
        .accept(&envelope)
        .await
        .is_err()
    {
        return Disposition::Retry;
    }
    let Ok((run_id, state)) = load_run(database, &request).await else {
        return Disposition::Retry;
    };
    if matches!(state.as_str(), "completed" | "failed") {
        return Disposition::Done;
    }
    let runs = ChannelRecapRunStore::new(database);
    match attempt_digest_manifest(source, &runs, run_id, &request).await {
        Ok(DigestManifestAttemptOutcome::RetryScheduled) | Err(_) => return Disposition::Retry,
        Ok(DigestManifestAttemptOutcome::Failed) => return Disposition::Done,
        Ok(DigestManifestAttemptOutcome::Accepted) => {}
    }
    let Ok(verified) = load_manifest(database, run_id).await else {
        return Disposition::Retry;
    };
    let state = load_run(database, &request).await.map(|value| value.1);
    if matches!(state.as_deref(), Ok("manifest_verified"))
        && runs
            .transition(
                run_id,
                ChannelRecapRunState::ManifestVerified,
                ChannelRecapRunState::ContextPrepared,
            )
            .await
            .is_err()
    {
        return Disposition::Retry;
    }
    let policy = ChannelRecapContextPolicy {
        max_sources: 100,
        max_channels: 20,
        max_characters: context_characters,
    };
    let context = match prepare_channel_recap_context(&verified, policy) {
        Ok(context) => context,
        Err(ChannelRecapContextError::ContextBudget) => {
            return settle_context_failure(&runs, run_id, &request).await;
        }
        Err(_) => return Disposition::Retry,
    };
    let language = output_language(request.output_language);
    let Ok(provider_request) =
        build_channel_recap_provider_request(&context, language, max_output_tokens)
    else {
        return Disposition::Retry;
    };
    let outcome = match provider {
        RuntimeProvider::Scripted => {
            let provider = scripted_provider(&context);
            execute_pipeline(
                database,
                blobs,
                &provider,
                provider_timeout,
                run_id,
                provider_request,
                &context,
                &verified.digest_hex,
                language,
            )
            .await
        }
        RuntimeProvider::OpenRouter(provider) => {
            execute_pipeline(
                database,
                blobs,
                provider.as_ref(),
                provider_timeout,
                run_id,
                provider_request,
                &context,
                &verified.digest_hex,
                language,
            )
            .await
        }
    };
    match outcome {
        Ok(_) => Disposition::Done,
        Err(_) => Disposition::Retry,
    }
}

#[derive(Debug)]
enum RuntimeProvider {
    Scripted,
    OpenRouter(Box<ControlledOpenRouter>),
}

fn runtime_provider(
    config: &Config,
    database: &Database,
    limiter: Arc<RateLimiter>,
) -> Result<RuntimeProvider, WorkerSetupError> {
    if config.channel_recap.provider_mode == ChannelRecapProviderMode::Scripted {
        tracing::warn!(
            provider_mode = "scripted",
            "channel recap answers every request with fixed synthetic text"
        );
        return Ok(RuntimeProvider::Scripted);
    }
    openrouter_provider(config, database, limiter)
        .map(RuntimeProvider::OpenRouter)
        .map_err(|_| WorkerSetupError::Provider)
}

#[allow(clippy::too_many_arguments, reason = "typed pipeline boundary")]
async fn execute_pipeline<P: LlmProvider>(
    database: &Database,
    blobs: &BlobStore,
    provider: &P,
    timeout: Duration,
    run_id: uuid::Uuid,
    request: ratatoskr_knowledge::ChannelRecapProviderRequest,
    context: &PreparedChannelRecapContext,
    manifest_digest: &str,
    language: ChannelRecapOutputLanguage,
) -> Result<ratatoskr_knowledge::ChannelDigestRecap, ratatoskr_knowledge::ChannelRecapPipelineError>
{
    ChannelRecapPipeline::new(database, provider, blobs, timeout)
        .execute(run_id, request, context, manifest_digest, language)
        .await
}

async fn load_run(
    database: &Database,
    request: &KnowledgeChannelDigestRecapRequested,
) -> Result<(uuid::Uuid, String), Unavailable> {
    sqlx::query_as(
        "select recap_run_id, state from knowledge.channel_recap_runs
         where owner_ref = $1 and digest_run_id = $2 and manifest_digest_hex = $3
           and output_language = $4",
    )
    .bind(request.owner.to_string())
    .bind(request.digest_run_id.as_uuid())
    .bind(request.manifest_digest.hex.as_str())
    .bind(match request.output_language {
        OutputLanguage::Ru => "ru",
        OutputLanguage::En => "en",
    })
    .fetch_one(database.pool())
    .await
    .map_err(|_| Unavailable)
}

async fn load_manifest(
    database: &Database,
    recap_run_id: uuid::Uuid,
) -> Result<VerifiedDigestManifest, Unavailable> {
    let (digest_hex, manifest): (String, serde_json::Value) = sqlx::query_as(
        "select manifest_digest_hex, manifest from knowledge.channel_recap_manifests
         where recap_run_id = $1",
    )
    .bind(recap_run_id)
    .fetch_one(database.pool())
    .await
    .map_err(|_| Unavailable)?;
    Ok(VerifiedDigestManifest {
        digest_hex,
        manifest: serde_json::from_value(manifest).map_err(|_| Unavailable)?,
    })
}

async fn settle_context_failure(
    runs: &ChannelRecapRunStore<'_>,
    recap_run_id: uuid::Uuid,
    request: &KnowledgeChannelDigestRecapRequested,
) -> Disposition {
    let fact: Result<KnowledgeChannelDigestRecapFailed, _> =
        serde_json::from_value(serde_json::json!({
            "owner": request.owner,
            "operation_id": request.operation_id,
            "digest_run_id": request.digest_run_id,
            "manifest_digest": request.manifest_digest,
            "failure_code": ChannelDigestRecapFailureCode::ContextBudget,
            "failed_at": WireTimestamp::now(),
        }));
    let Ok(fact) = fact else {
        return Disposition::Retry;
    };
    match runs
        .settle_failed(recap_run_id, ChannelRecapRunState::ContextPrepared, &fact)
        .await
    {
        Ok(()) => Disposition::Done,
        Err(_) => Disposition::Retry,
    }
}

fn output_language(language: OutputLanguage) -> ChannelRecapOutputLanguage {
    match language {
        OutputLanguage::Ru => ChannelRecapOutputLanguage::Ru,
        OutputLanguage::En => ChannelRecapOutputLanguage::En,
    }
}

fn scripted_provider(context: &PreparedChannelRecapContext) -> ScriptedProvider {
    let citation = context
        .sources
        .first()
        .map_or_default(|source| source.revision_ref.clone());
    // What a model returns: the text and warnings only. Language, digest and coverage are
    // composed by the pipeline from the run.
    let result = serde_json::json!({
        "headline": "Synthetic channel recap",
        "overview": "The selected synthetic channel evidence contains a bounded update.",
        "topics": [{
            "label": "Channel update",
            "summary": "A grounded update is available in the cited source revision.",
            "citations": [citation]
        }],
        "notable_items": [],
        "warnings": []
    });
    let response = serde_json::to_vec(&result).map(|bytes| ProviderResponse {
        bytes,
        request_id: Some("scripted-channel-recap".to_owned()),
        usage: ProviderUsage {
            input_tokens: u64::try_from(context.estimated_tokens).unwrap_or(u64::MAX),
            output_tokens: 64,
        },
    });
    ScriptedProvider::new([response.map_err(|_| ratatoskr_knowledge::ProviderError::Internal)])
}
