#![forbid(unsafe_code)]

//! Ratatoskr Knowledge service process.

use std::future::IntoFuture as _;
use std::sync::Arc;
use std::time::Duration;

use ratatoskr_knowledge::{
    BlobStore, BudgetLedger, BudgetLimits, ChunkPolicy, Config, ControlledEmbeddings, Database,
    DeletionReceipt, EmbeddingsSettings, HttpEmbeddings, HybridRetriever, Indexer, IndexerLimits,
    IndexingIdentity, ModelUsage, RateLimiter, ResultReaderSecret, RetryPolicy, TokenPrices,
    collect_pending_blobs, init_telemetry,
};
use ratatoskr_knowledge_service::{
    BusWorkers, HybridSearchRetriever, Lifecycle, Listener, Metrics, QuestionsApi, admin_router,
    api_router, capabilities_router, inference_limiter, library_router, model_usage_router,
    questions_router, reanalysis_router, spawn_questions,
};
use ratatoskr_service_runtime::{Readiness, Supervisor};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load()?;
    match std::env::args().nth(1).as_deref() {
        Some("check-config") => return Ok(()),
        Some("delete-source") => return run_delete_source_job(config).await,
        Some("delete-tenant") => return run_delete_tenant_job(config).await,
        Some("reindex-embeddings") => return run_reindex_embeddings_job(config).await,
        Some("reindex-search-documents") => return run_reindex_search_documents_job(config).await,
        _ => {}
    }
    init_telemetry()?;
    let (blobs, database) = open_storage(&config).await?;

    let has_workers = config.channel_recap.enabled || config.ingest.enabled;
    let lifecycle = if has_workers {
        Lifecycle::starting_with_workers()
    } else {
        Lifecycle::starting()
    };
    let metrics = Arc::new(Metrics::new());
    let shutdown = CancellationToken::new();
    let limiter = inference_limiter(&config)?;
    let workers = if has_workers {
        let workers = BusWorkers::new(
            config.clone(),
            database.clone(),
            blobs.clone(),
            lifecycle.clone(),
            Arc::clone(&limiter),
            Arc::clone(&metrics),
        );
        Some(workers.start(shutdown.clone())?)
    } else {
        None
    };

    // One shared control stack backs both background indexing and hybrid
    // search; without an embeddings credential both stay offline.
    let stack = build_embeddings_stack(&config, &database)?;
    if let Some(stack) = &stack {
        warn_of_other_identities(&database, stack).await?;
    }
    let retriever: Option<Arc<HybridSearchRetriever>> = match &stack {
        Some(stack) => Some(Arc::new(HybridRetriever::new(
            stack.controlled_embeddings()?,
        ))),
        None => None,
    };
    // Search answers by text without the indexer, so its state is no part of readiness.
    let mut background = Supervisor::new(Readiness::new(), shutdown.clone());
    if let Some(stack) = &stack {
        spawn_indexing_worker(
            &mut background,
            build_indexer(&config, &database, stack)?,
            Duration::from_millis(config.limits.embeddings_poll_interval_ms),
            &metrics,
        );
    }
    let embeddings = stack
        .as_ref()
        .map(EmbeddingStack::controlled_embeddings)
        .transpose()?;
    let wake = spawn_questions(&mut background, &config, &database, limiter, embeddings)?;

    let listeners = bind_listeners(&config, &lifecycle).await?;
    lifecycle.mark_ready();
    let shutdown_timeout = Duration::from_millis(config.limits.shutdown_timeout_ms);
    let serve_result = serve_listeners(
        listeners,
        Planes {
            lifecycle,
            database: database.clone(),
            blobs,
            metrics,
            retriever,
            result_reader_secret: config.channel_recap.result_reader_service_secret.clone(),
            model_usage: ModelUsage::new(database.clone(), &config),
            questions: QuestionsApi::new(&database, wake),
            ingests: config.ingest.enabled,
        },
        &shutdown,
        shutdown_timeout,
    )
    .await;
    shutdown.cancel();
    background.drain(shutdown_timeout).await?;
    if let Some(workers) = workers {
        workers.await??;
    }
    serve_result?;
    database.close().await;
    Ok(())
}

/// Opens the blob root and the database, applies the schema and finishes any deletion whose rows
/// committed before its bytes were collected.
async fn open_storage(
    config: &Config,
) -> Result<(BlobStore, Database), Box<dyn std::error::Error>> {
    tokio::fs::create_dir_all(&config.storage.blob_root).await?;
    let blobs = BlobStore::for_config(config);
    let database = Database::connect(
        &config.storage.database_url,
        config.limits.database_connections,
        Duration::from_millis(config.limits.database_acquire_timeout_ms),
    )
    .await?;
    database.apply_schema().await?;
    let recovered = collect_pending_blobs(&database, &blobs).await?;
    if !recovered.is_empty() {
        tracing::info!(recovered_blobs = recovered.len(), "collected queued blobs");
    }
    Ok((blobs, database))
}

/// One-shot `delete-source` job: strict config, scoped deletion, receipt.
///
/// Exits zero on full success; any failure surfaces as a nonzero exit
/// with completed work already persisted by the deletion transaction.
async fn run_delete_source_job(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    let arguments = std::env::args().skip(2).collect::<Vec<_>>();
    let [tenant_ref, owner_context, source_document_id] = arguments.as_slice() else {
        return Err("usage: delete-source <tenant> <owner_context> <source_document_id>".into());
    };
    let (database, blobs) = connect_job_stack(&config).await?;
    let receipt = ratatoskr_knowledge::delete_source(
        &database,
        &blobs,
        tenant_ref,
        owner_context,
        source_document_id,
    )
    .await?;
    print_deletion_receipt(&receipt);
    database.close().await;
    Ok(())
}

/// One-shot `delete-tenant` job: strict config, tenant deletion, receipt.
async fn run_delete_tenant_job(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    let arguments = std::env::args().skip(2).collect::<Vec<_>>();
    let [tenant_ref] = arguments.as_slice() else {
        return Err("usage: delete-tenant <tenant>".into());
    };
    let (database, blobs) = connect_job_stack(&config).await?;
    let receipt = ratatoskr_knowledge::delete_tenant(&database, &blobs, tenant_ref).await?;
    print_deletion_receipt(&receipt);
    database.close().await;
    Ok(())
}

/// One-shot `reindex-embeddings` job: strict config, planned execution,
/// printed totals, and honest exit codes. Zero on full success; nonzero
/// when any source failed, with completed per-source work persisted.
async fn run_reindex_embeddings_job(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    let arguments = std::env::args().skip(2).collect::<Vec<_>>();
    let scope = parse_reindex_scope("reindex-embeddings", &arguments)?;
    if config.provider.embeddings.is_none() {
        return Err("reindex-embeddings requires embeddings configuration".into());
    }
    let (database, _blobs) = connect_job_stack(&config).await?;
    let stack = build_embeddings_stack(&config, &database)?
        .ok_or("reindex-embeddings requires embeddings configuration")?;
    let policy = ChunkPolicy::new(
        config.limits.chunk_target_characters,
        config.limits.chunk_overlap_characters,
    )?;
    let summary = ratatoskr_knowledge::execute_reindex(
        &database,
        &stack.controlled_embeddings()?,
        policy,
        config.limits.embeddings_max_input_characters,
        &scope,
        print_reindex_progress,
    )
    .await?;
    print_reindex_totals(summary.sources_processed, summary.failures);
    database.close().await;
    if summary.failures > 0 {
        return Err(format!(
            "reindex-embeddings finished with {} failed source(s)",
            summary.failures
        )
        .into());
    }
    Ok(())
}

/// One-shot search rebuild: no source acquisition, only durable calculated
/// inputs created by the persist transaction.
async fn run_reindex_search_documents_job(
    config: Config,
) -> Result<(), Box<dyn std::error::Error>> {
    let arguments = std::env::args().skip(2).collect::<Vec<_>>();
    let scope = parse_reindex_scope("reindex-search-documents", &arguments)?;
    let (database, _blobs) = connect_job_stack(&config).await?;
    let summary = ratatoskr_knowledge::rebuild_search_documents(
        &database,
        &scope,
        print_search_reindex_progress,
    )
    .await?;
    print_search_reindex_totals(summary.sources_processed, summary.failures);
    database.close().await;
    if summary.failures > 0 {
        return Err(format!(
            "reindex-search-documents finished with {} failed source(s)",
            summary.failures
        )
        .into());
    }
    Ok(())
}

/// Parses the shared, deliberately small reindex job scope grammar.
///
/// `--source-doc` is intentionally paired with `--tenant`: a logical
/// document identifier is only unique within its tenant and owner context.
fn parse_reindex_scope(
    command: &str,
    arguments: &[String],
) -> Result<ratatoskr_knowledge::ReindexScope, Box<dyn std::error::Error>> {
    match arguments {
        [] => Ok(ratatoskr_knowledge::ReindexScope::unrestricted()),
        [flag, tenant_ref] if flag == "--tenant" => {
            Ok(ratatoskr_knowledge::ReindexScope::for_tenant(tenant_ref))
        }
        [tenant_flag, tenant_ref, source_flag, source]
            if tenant_flag == "--tenant" && source_flag == "--source-doc" =>
        {
            let (owner_context, source_document_id) = source
                .split_once(':')
                .ok_or("--source-doc must be <owner_context>:<document_id>")?;
            if owner_context.is_empty() || source_document_id.is_empty() {
                return Err("--source-doc must be <owner_context>:<document_id>".into());
            }
            Ok(ratatoskr_knowledge::ReindexScope::for_source(
                tenant_ref,
                owner_context,
                source_document_id,
            ))
        }
        _ => Err(format!(
            "usage: {command} [--tenant <ref> [--source-doc <owner_context>:<document_id>]]"
        )
        .into()),
    }
}

/// Prints one committed search-projection rebuild result.
fn print_search_reindex_progress(source_ref_id: impl std::fmt::Display) {
    use std::io::Write as _;
    let _ignored = writeln!(std::io::stdout(), "source {source_ref_id} rebuilt");
}

/// Prints one search-rebuild job's final summary.
fn print_search_reindex_totals(processed: usize, failed: usize) {
    use std::io::Write as _;
    let _ignored = writeln!(
        std::io::stdout(),
        "reindex-search-documents processed={processed} failed={failed}"
    );
}

/// Prints one committed embeddings reindex result in deterministic plan order.
fn print_reindex_progress(
    source_ref_id: impl std::fmt::Display,
    outcome: ratatoskr_knowledge::ReindexSourceOutcome,
) {
    use std::io::Write as _;
    let text = match outcome {
        ratatoskr_knowledge::ReindexSourceOutcome::Rebuilt { chunks } => {
            format!("source {source_ref_id} chunks={chunks}")
        }
        ratatoskr_knowledge::ReindexSourceOutcome::Failed => {
            format!("source {source_ref_id} failed")
        }
    };
    let _ignored = writeln!(std::io::stdout(), "{text}");
}

/// Prints the one-line job totals as plain stdout.
fn print_reindex_totals(processed: usize, failed: usize) {
    use std::io::Write as _;
    let _ignored = writeln!(
        std::io::stdout(),
        "reindex-embeddings processed={processed} failed={failed}"
    );
}

/// Connects the job's database and owned blob root without starting the
/// admin listener, the indexing worker, or telemetry.
async fn connect_job_stack(
    config: &Config,
) -> Result<(Database, BlobStore), Box<dyn std::error::Error>> {
    tokio::fs::create_dir_all(&config.storage.blob_root).await?;
    let database = Database::connect(
        &config.storage.database_url,
        config.limits.database_connections,
        Duration::from_millis(config.limits.database_acquire_timeout_ms),
    )
    .await?;
    database.apply_schema().await?;
    let blobs = BlobStore::for_config(config);
    Ok((database, blobs))
}

/// Prints the machine-readable receipt summary as plain stdout lines.
fn print_deletion_receipt(receipt: &DeletionReceipt) {
    use std::io::Write as _;
    let mut stdout = std::io::stdout();
    let counts = &receipt.counts;
    let _ignored = writeln!(
        stdout,
        "deleted scope={} tenant={}",
        receipt.scope.as_str(),
        receipt.scope.tenant_ref()
    );
    let _ignored = writeln!(
        stdout,
        "deleted source_refs={} analysis_runs={} analysis_attempts={} \
         analysis_outputs={} search_projection_inputs={} search_documents={} embedding_chunks={} \
         embedding_failures={} channel_recap_rows={}",
        counts.source_refs,
        counts.analysis_runs,
        counts.analysis_attempts,
        counts.analysis_outputs,
        counts.search_projection_inputs,
        counts.search_documents,
        counts.embedding_chunks,
        counts.embedding_failures,
        counts.channel_recap_rows
    );
    let _ignored = writeln!(
        stdout,
        "removed_blobs={} recovered_blobs={} external_source_blobs={}",
        receipt.blob_digests_removed.len(),
        receipt.recovered_digests_removed.len(),
        receipt.external_source_blob_digests.len()
    );
}

/// Shared embeddings controls backing every production call path.
struct EmbeddingStack {
    settings: EmbeddingsSettings,
    limiter: Arc<RateLimiter>,
    ledger: BudgetLedger,
    limits: BudgetLimits,
    prices: TokenPrices,
}

impl EmbeddingStack {
    /// Builds one controlled adapter over the shared limiter and ledger.
    ///
    /// # Errors
    ///
    /// Returns [`ratatoskr_knowledge::EmbeddingsWireError`] when the
    /// validated settings cannot build a transport.
    fn controlled_embeddings(
        &self,
    ) -> Result<ControlledEmbeddings<HttpEmbeddings>, ratatoskr_knowledge::EmbeddingsWireError>
    {
        let adapter = HttpEmbeddings::new(self.settings.clone())?;
        Ok(ControlledEmbeddings::new(
            adapter,
            Arc::clone(&self.limiter),
            self.ledger.clone(),
            self.limits,
            self.prices,
        ))
    }
}

/// Names the reindex job when stored vectors belong to another provider, model or version. Startup
/// changes no vector: a full reindex costs provider calls, so the operator starts it.
async fn warn_of_other_identities(
    database: &Database,
    stack: &EmbeddingStack,
) -> Result<(), ratatoskr_knowledge::PersistenceError> {
    let identity = IndexingIdentity {
        provider: stack.settings.backend.as_str().to_owned(),
        model: stack.settings.model.clone(),
        prompt_version: stack.settings.prompt_version.clone(),
    };
    let sources =
        ratatoskr_knowledge::count_sources_of_other_identities(database.pool(), &identity).await?;
    if sources > 0 {
        tracing::warn!(
            sources,
            provider = identity.provider,
            model = identity.model,
            "stored vectors belong to another embeddings identity and are found by text only; \
             run reindex-embeddings"
        );
    }
    Ok(())
}

/// Builds the shared embeddings controls; `None` keeps the process offline.
fn build_embeddings_stack(
    config: &Config,
    database: &Database,
) -> Result<Option<EmbeddingStack>, Box<dyn std::error::Error>> {
    let Some(embeddings) = &config.provider.embeddings else {
        return Ok(None);
    };
    let dimensions = u16::try_from(embeddings.dimensions)
        .map_err(|_| Box::<dyn std::error::Error>::from("embeddings dimensions must fit u16"))?;
    let spacing =
        Duration::try_from_secs_f64(60.0 / f64::from(config.limits.embeddings_requests_per_minute))
            .map_err(|_| {
                Box::<dyn std::error::Error>::from("embeddings rate must divide a minute")
            })?;
    let settings = EmbeddingsSettings {
        backend: embeddings.backend,
        base_url: embeddings.base_url.clone(),
        model: embeddings.model.clone(),
        credential: embeddings.api_key.clone(),
        input_micro_usd_per_mtoken: embeddings.input_micro_usd_per_mtoken,
        dimensions,
        prompt_version: embeddings.prompt_version.clone(),
        max_input_characters: config.limits.embeddings_max_input_characters,
        response_byte_cap: config.limits.raw_response_bytes,
        call_deadline: Duration::from_millis(config.limits.embeddings_timeout_ms),
        connect_timeout: Duration::from_millis(config.limits.embeddings_timeout_ms)
            .min(Duration::from_secs(5)),
        retry: RetryPolicy::new(3, 200, 2_000),
    };
    Ok(Some(EmbeddingStack {
        settings,
        limiter: Arc::new(RateLimiter::new(spacing)),
        ledger: BudgetLedger::new(database.pool().clone()),
        limits: config.limits.embeddings_budget(),
        prices: TokenPrices {
            input_micro_usd_per_mtoken: embeddings.input_micro_usd_per_mtoken,
            output_micro_usd_per_mtoken: 0,
        },
    }))
}

type EmbeddingIndexer = Indexer<ControlledEmbeddings<HttpEmbeddings>>;

fn build_indexer(
    config: &Config,
    database: &Database,
    stack: &EmbeddingStack,
) -> Result<EmbeddingIndexer, Box<dyn std::error::Error>> {
    let policy = ChunkPolicy::new(
        config.limits.chunk_target_characters,
        config.limits.chunk_overlap_characters,
    )?;
    Ok(Indexer::new(
        database,
        stack.controlled_embeddings()?,
        policy,
        IndexerLimits {
            batch_sources: usize::try_from(config.limits.embeddings_batch_sources)
                .unwrap_or(usize::MAX),
            max_input_characters: config.limits.embeddings_max_input_characters,
            max_failure_attempts: i32::try_from(config.limits.embeddings_max_failure_attempts)
                .unwrap_or(i32::MAX),
        },
    ))
}

/// Supervises the single indexing poll task.
///
/// The first pass runs at startup; quiet passes then repeat on the poll interval. A shutdown drops
/// a pass where it stands: each source commits on its own, and a cancelled call is counted.
fn spawn_indexing_worker(
    background: &mut Supervisor,
    indexer: EmbeddingIndexer,
    poll_interval: Duration,
    metrics: &Arc<Metrics>,
) {
    let indexer = Arc::new(indexer);
    let metrics = Arc::clone(metrics);
    background.spawn("embedding_indexer", move |attempt| {
        let indexer = Arc::clone(&indexer);
        let metrics = Arc::clone(&metrics);
        async move {
            attempt.component.ready();
            let mut interval = tokio::time::interval(poll_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let work = async {
                loop {
                    interval.tick().await;
                    run_indexing_pass(&indexer, &metrics).await;
                }
            };
            attempt.shutdown.run_until_cancelled(work).await;
            Ok(())
        }
    });
}

/// Runs passes until one indexes nothing or meets a provider failure.
///
/// The next pass then waits for the poll interval, so a provider that is down or a spent budget
/// does not make the loop spin.
async fn run_indexing_pass(indexer: &EmbeddingIndexer, metrics: &Metrics) {
    loop {
        match indexer.process_pending().await {
            Ok(outcome) => {
                metrics.record_index_pass();
                metrics.record_indexed(outcome.indexed);
                metrics.record_index_failures(outcome.failed);
                if outcome.indexed == 0 || outcome.provider_failed {
                    return;
                }
            }
            Err(_) => return,
        }
    }
}

/// The two bound sockets: operator health and the domain API.
struct Listeners {
    operator: tokio::net::TcpListener,
    api: tokio::net::TcpListener,
}

/// Binds the operator and API sockets and records each in the lifecycle that readiness reads.
async fn bind_listeners(
    config: &Config,
    lifecycle: &Lifecycle,
) -> Result<Listeners, Box<dyn std::error::Error>> {
    let operator = tokio::net::TcpListener::bind(config.admin.listen_address).await?;
    lifecycle.mark_listener_bound(Listener::Operator);
    let api = tokio::net::TcpListener::bind(config.api.listen_address).await?;
    lifecycle.mark_listener_bound(Listener::Api);
    Ok(Listeners { operator, api })
}

/// Dependencies behind the operator and API routers.
struct Planes {
    lifecycle: Lifecycle,
    database: Database,
    blobs: BlobStore,
    metrics: Arc<Metrics>,
    retriever: Option<Arc<HybridSearchRetriever>>,
    result_reader_secret: Option<ResultReaderSecret>,
    model_usage: ModelUsage,
    questions: QuestionsApi,
    /// Whether this process makes the analyses of sources.
    ingests: bool,
}

/// Serves both listeners until a signal begins the shutdown, then waits for both to
/// finish within the shutdown bound.
async fn serve_listeners(
    listeners: Listeners,
    planes: Planes,
    shutdown: &CancellationToken,
    shutdown_timeout: Duration,
) -> Result<(), Box<dyn std::error::Error>> {
    let Planes {
        lifecycle,
        database,
        blobs,
        metrics,
        retriever,
        result_reader_secret,
        model_usage,
        questions,
        ingests,
    } = planes;
    let operator = axum::serve(
        listeners.operator,
        admin_router(lifecycle.clone(), Arc::clone(&metrics)),
    )
    .with_graceful_shutdown(shutdown.clone().cancelled_owned())
    .into_future();
    let api = axum::serve(
        listeners.api,
        api_router(database.clone(), metrics, retriever, result_reader_secret)
            .merge(library_router(database.clone(), blobs))
            .merge(reanalysis_router(database, ingests))
            .merge(capabilities_router(&questions))
            .merge(model_usage_router(model_usage))
            .merge(questions_router(questions)),
    )
    .with_graceful_shutdown(shutdown.clone().cancelled_owned())
    .into_future();
    let servers = async { tokio::try_join!(operator, api) };
    tokio::pin!(servers);
    tokio::select! {
        result = &mut servers => {
            result?;
        }
        result = shutdown_signal() => {
            result?;
            lifecycle.begin_drain();
            shutdown.cancel();
            tokio::time::timeout(shutdown_timeout, &mut servers).await??;
        }
    }
    Ok(())
}

#[cfg(unix)]
async fn shutdown_signal() -> Result<(), std::io::Error> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() -> Result<(), std::io::Error> {
    tokio::signal::ctrl_c().await
}
