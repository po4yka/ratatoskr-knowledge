#![forbid(unsafe_code)]
#![deny(missing_docs)]

//! Process boundary for Ratatoskr Knowledge.

mod admin;
mod api;
mod api_analyses;
mod api_library;
mod api_removal;
mod api_usage;
mod bus;
mod cancels;
mod channel_recap;
mod deferral;
mod inbox_cleanup;
mod ingest;
mod ingest_deletion;
mod ingest_handlers;
mod ingest_notes;
mod metrics;
mod outbox_gauge;
mod provider_runtime;
mod questions;
mod reanalysis;
mod workers;

use ratatoskr_knowledge::{ControlledEmbeddings, HttpEmbeddings, HybridRetriever};

pub use admin::{Lifecycle, Listener, admin_router};
pub use api::{CHANNEL_DIGEST_RESULT_ROUTE, api_router, capabilities_router};
pub use api_removal::library_router;
pub use api_usage::model_usage_router;
pub use ingest::{EVENTS_STREAM, IngestFamily, TERMINAL_DELIVERY};
pub use metrics::Metrics;
pub use provider_runtime::{IngestProvider, ProviderRuntimeError, inference_limiter};
pub use questions::{QuestionsApi, questions_router, spawn_questions};
pub use reanalysis::reanalysis_router;
pub use workers::{BusWorkers, REDELIVERY, WorkerSetupError, WorkersHandle};

/// The production hybrid retrieval selector over the controlled embeddings
/// adapter.
pub type HybridSearchRetriever = HybridRetriever<ControlledEmbeddings<HttpEmbeddings>>;
