//! Bounded label-free operator counters rendered as Prometheus text.

use std::fmt::Write as _;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};

use ratatoskr_knowledge::{DeferredStats, RankingPath};

/// Label-free counters shared by the indexing worker and the operator plane.
///
/// Every field is an independent monotonic counter; no labels exist, so the
/// exposition stays bounded regardless of traffic shape.
#[derive(Debug, Default)]
pub struct Metrics {
    embedding_index_passes: AtomicU64,
    embedding_sources_indexed: AtomicU64,
    embedding_index_failures: AtomicU64,
    search_browse: AtomicU64,
    search_lexical: AtomicU64,
    search_hybrid: AtomicU64,
    channel_recap_redeliveries: AtomicU64,
    ingest_redeliveries: AtomicU64,
    channel_recap_source_up: AtomicBool,
    /// Empty until the outbox was read once.
    outbox_undeliverable: OnceLock<AtomicI64>,
    /// How many deliveries wait, and the seconds of the oldest. Empty until they were read once.
    deferred: OnceLock<(AtomicI64, AtomicI64)>,
}

impl Metrics {
    /// Creates zeroed counters.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records one completed background indexing pass.
    pub fn record_index_pass(&self) {
        self.embedding_index_passes.fetch_add(1, Ordering::Relaxed);
    }

    /// Records sources embedded and persisted during one pass.
    pub fn record_indexed(&self, count: usize) {
        self.embedding_sources_indexed
            .fetch_add(saturate(count), Ordering::Relaxed);
    }

    /// Records sources whose indexing failed during one pass.
    pub fn record_index_failures(&self, count: usize) {
        self.embedding_index_failures
            .fetch_add(saturate(count), Ordering::Relaxed);
    }

    /// Records one recap message scheduled for redelivery after a transient failure.
    pub fn record_channel_recap_redelivery(&self) {
        self.channel_recap_redeliveries
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Records one ingest delivery scheduled for redelivery after a retryable failure.
    pub fn record_ingest_redelivery(&self) {
        self.ingest_redeliveries.fetch_add(1, Ordering::Relaxed);
    }

    /// Records whether the channel-digests API answered its last probe.
    ///
    /// This is reported, never a readiness condition: Knowledge answers library traffic without it.
    pub fn set_channel_recap_source_up(&self, up: bool) {
        self.channel_recap_source_up.store(up, Ordering::Relaxed);
    }

    /// Records how many facts of the outbox will never be published.
    pub fn set_outbox_undeliverable(&self, facts: i64) {
        self.outbox_undeliverable
            .get_or_init(AtomicI64::default)
            .store(facts, Ordering::Relaxed);
    }

    /// Records how many deliveries wait for a budget or an operator, and how long the oldest does.
    pub fn set_deferred(&self, stats: DeferredStats) {
        let (waiting, oldest) = self.deferred.get_or_init(Default::default);
        waiting.store(stats.waiting, Ordering::Relaxed);
        oldest.store(stats.oldest_seconds, Ordering::Relaxed);
    }

    /// Records which ranking path served one search request.
    pub fn record_ranking_path(&self, path: RankingPath) {
        let counter = match path {
            RankingPath::BrowseRecent => &self.search_browse,
            RankingPath::LexicalOnly => &self.search_lexical,
            RankingPath::Hybrid => &self.search_hybrid,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Renders the Prometheus exposition text.
    #[must_use]
    pub fn render(&self) -> String {
        let mut text =
            String::from("# TYPE knowledge_process_info gauge\nknowledge_process_info 1\n");
        push_counter(
            &mut text,
            "embedding_index_passes_total",
            self.embedding_index_passes.load(Ordering::Relaxed),
        );
        push_counter(
            &mut text,
            "embedding_sources_indexed_total",
            self.embedding_sources_indexed.load(Ordering::Relaxed),
        );
        push_counter(
            &mut text,
            "embedding_index_failures_total",
            self.embedding_index_failures.load(Ordering::Relaxed),
        );
        push_counter(
            &mut text,
            "search_browse_total",
            self.search_browse.load(Ordering::Relaxed),
        );
        push_counter(
            &mut text,
            "search_lexical_total",
            self.search_lexical.load(Ordering::Relaxed),
        );
        push_counter(
            &mut text,
            "search_hybrid_total",
            self.search_hybrid.load(Ordering::Relaxed),
        );
        push_counter(
            &mut text,
            "knowledge_channel_recap_redeliveries_total",
            self.channel_recap_redeliveries.load(Ordering::Relaxed),
        );
        push_counter(
            &mut text,
            "knowledge_ingest_redeliveries_total",
            self.ingest_redeliveries.load(Ordering::Relaxed),
        );
        let _ = writeln!(
            text,
            "# TYPE knowledge_channel_recap_source_up gauge\nknowledge_channel_recap_source_up {}",
            u8::from(self.channel_recap_source_up.load(Ordering::Relaxed))
        );
        if let Some(facts) = self.outbox_undeliverable.get() {
            let _ = writeln!(
                text,
                "# TYPE ratatoskr_knowledge_outbox_undeliverable gauge\nratatoskr_knowledge_outbox_undeliverable {}",
                facts.load(Ordering::Relaxed)
            );
        }
        if let Some((waiting, oldest)) = self.deferred.get() {
            for (name, value) in [
                ("ratatoskr_knowledge_deferred_deliveries", waiting),
                ("ratatoskr_knowledge_deferred_oldest_seconds", oldest),
            ] {
                let value = value.load(Ordering::Relaxed);
                let _ = writeln!(text, "# TYPE {name} gauge\n{name} {value}");
            }
        }
        text
    }
}

fn saturate(count: usize) -> u64 {
    u64::try_from(count).unwrap_or(u64::MAX)
}

fn push_counter(text: &mut String, name: &str, value: u64) {
    let _ = writeln!(text, "# TYPE {name} counter\n{name} {value}");
}
