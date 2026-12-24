use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use axum::Router;
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::get;
use ratatoskr_service_runtime::Readiness;

use crate::Metrics;

const STORAGE_READY: u8 = 1;
const WORKERS_REQUIRED: u8 = 2;
const DRAINING: u8 = 4;
const OPERATOR_BOUND: u8 = 8;
const API_BOUND: u8 = 16;

/// One of the two HTTP listeners the readiness check waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Listener {
    /// Health, metrics and build identity.
    Operator,
    /// Capabilities, search and user-content routes.
    Api,
}

/// Shared process lifecycle used by readiness checks.
#[derive(Debug, Clone)]
pub struct Lifecycle {
    state: Arc<AtomicU8>,
    workers: Readiness,
}

impl Lifecycle {
    /// Creates a starting lifecycle of a process without bus workers.
    #[must_use]
    pub fn starting() -> Self {
        Self::with_state(0)
    }

    /// Creates a starting lifecycle that is ready only while every bus worker is.
    #[must_use]
    pub fn starting_with_workers() -> Self {
        Self::with_state(WORKERS_REQUIRED)
    }

    fn with_state(state: u8) -> Self {
        Self {
            state: Arc::new(AtomicU8::new(state)),
            workers: Readiness::new(),
        }
    }

    /// The readiness that the supervisor of the bus workers reports to. It is not ready until the
    /// first worker is, so a process that still waits for the bus is not ready either.
    #[must_use]
    pub fn workers(&self) -> Readiness {
        self.workers.clone()
    }

    /// Records that one listener is bound; readiness waits for both.
    pub fn mark_listener_bound(&self, listener: Listener) {
        let bit = match listener {
            Listener::Operator => OPERATOR_BOUND,
            Listener::Api => API_BOUND,
        };
        self.state.fetch_or(bit, Ordering::AcqRel);
    }

    /// Marks storage startup complete.
    pub fn mark_ready(&self) {
        self.state.fetch_or(STORAGE_READY, Ordering::AcqRel);
    }

    /// Starts drain and makes readiness fail.
    pub fn begin_drain(&self) {
        self.state.fetch_or(DRAINING, Ordering::AcqRel);
    }

    /// Whether `/ready` would report ready: storage is up, both listeners are bound, no drain has
    /// begun, and every bus worker is ready.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        let state = self.state.load(Ordering::Acquire);
        state & STORAGE_READY != 0
            && state & OPERATOR_BOUND != 0
            && state & API_BOUND != 0
            && state & DRAINING == 0
            && (state & WORKERS_REQUIRED == 0 || self.workers.is_ready())
    }
}
/// Shared state behind every operator-plane route.
#[derive(Debug, Clone)]
struct AdminState {
    lifecycle: Lifecycle,
    metrics: Arc<Metrics>,
}

/// Builds the loopback operator router over lifecycle and metrics handles.
///
/// It serves `/live`, `/ready`, `/metrics` and `/version` only; the library surface is on the API
/// router (XR-021 CONTRACTS.md R2-01).
pub fn admin_router(lifecycle: Lifecycle, metrics: Arc<Metrics>) -> Router {
    Router::new()
        .route("/live", get(live))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics_route))
        .route("/version", get(version))
        .with_state(AdminState { lifecycle, metrics })
        .layer(middleware::from_fn(no_store))
}

async fn live() -> StatusCode {
    StatusCode::OK
}

async fn ready(axum::extract::State(state): axum::extract::State<AdminState>) -> StatusCode {
    if state.lifecycle.is_ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn metrics_route(axum::extract::State(state): axum::extract::State<AdminState>) -> String {
    state.metrics.render()
}

async fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// Marks every response uncacheable; shared by the operator and API routers.
pub(crate) async fn no_store(request: axum::extract::Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}
