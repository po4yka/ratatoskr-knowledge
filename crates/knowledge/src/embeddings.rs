//! Narrow embeddings provider seam beside the chat-completions seam.
//!
//! The seam mirrors the chat-completions discipline of [`crate::provider`]
//! and [`crate::openrouter`]: one RPITIT trait, one deterministic scripted
//! fake, and one control wrapper composing rate admission, durable budget
//! refusal, bounded tracing, and usage recording. The real adapter is
//! [`crate::HttpEmbeddings`].

use std::collections::VecDeque;
use std::future::{Future, ready};
use std::sync::{Arc, Mutex};

use sha2::{Digest, Sha256};

use crate::{
    BudgetError, BudgetLedger, BudgetLimits, ProviderError, ProviderFailure, ProviderFailureClass,
    ProviderUsage, RateLimiter, TokenPrices,
};

/// Adapter and model identity declared by every embeddings implementation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddingIdentity {
    /// Stable adapter name recorded on attempts and ledger windows.
    pub provider: String,
    /// Concrete upstream embeddings model id.
    pub model: String,
    /// Declared vector dimensionality every response must satisfy.
    pub dimensions: u16,
    /// Opaque reviewed label documenting any input-prefixing policy.
    pub prompt_version: String,
}

/// One successful embeddings call: one vector per input plus bounded usage.
#[derive(Debug, Clone, PartialEq)]
pub struct EmbeddingResponse {
    /// One vector per requested input, in request order.
    pub vectors: Vec<Vec<f32>>,
    /// Provider-counted input tokens for spend accounting.
    pub input_tokens: u64,
}

/// Narrow provider-neutral embeddings boundary beside the chat seam.
pub trait EmbeddingProvider: Send + Sync {
    /// Returns the stable adapter, model, dimension, and prompt identity.
    fn identity(&self) -> EmbeddingIdentity;

    /// The most inputs of one request. [`ControlledEmbeddings`] splits a longer list, so rate, budget
    /// and usage are accounted for each request.
    fn inputs_per_request(&self) -> usize {
        usize::MAX
    }

    /// Embeds every input once, returning one vector per input in order.
    fn embed(
        &self,
        inputs: Vec<String>,
    ) -> impl Future<Output = Result<EmbeddingResponse, ProviderFailure>> + Send;
}

/// Bounded usage facts carried by one scripted embedding success.
///
/// Vectors never travel through the script: the fake derives them
/// deterministically from each input so identical inputs stay identical
/// across instances and calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScriptedEmbeddingSuccess {
    /// Provider-counted input tokens reported for the call.
    pub input_tokens: u64,
}

/// Ordered deterministic embeddings fake used by default tests.
#[derive(Debug, Clone)]
pub struct ScriptedEmbeddingProvider {
    dimensions: u16,
    scripts: Arc<Mutex<VecDeque<Result<ScriptedEmbeddingSuccess, ProviderError>>>>,
    requests: Arc<Mutex<Vec<Vec<String>>>>,
}

impl ScriptedEmbeddingProvider {
    /// Creates a fake with the declared dimensions and ordered outcomes.
    #[must_use]
    pub fn new(
        dimensions: u16,
        scripts: impl IntoIterator<Item = Result<ScriptedEmbeddingSuccess, ProviderError>>,
    ) -> Self {
        Self {
            dimensions,
            scripts: Arc::new(Mutex::new(scripts.into_iter().collect())),
            requests: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Returns the bounded inputs observed so far, one entry per call.
    ///
    /// # Errors
    ///
    /// Returns [`ProviderError::Internal`] when the capture lock was poisoned.
    pub fn requests(&self) -> Result<Vec<Vec<String>>, ProviderError> {
        let requests = self.requests.lock().map_err(|_| ProviderError::Internal)?;
        Ok(requests.clone())
    }

    /// Returns the observed call count.
    ///
    /// # Errors
    ///
    /// Returns [`ProviderError::Internal`] when the capture lock was poisoned.
    pub fn call_count(&self) -> Result<usize, ProviderError> {
        let requests = self.requests.lock().map_err(|_| ProviderError::Internal)?;
        Ok(requests.len())
    }

    fn record_and_pop(&self, inputs: &[String]) -> Result<EmbeddingResponse, ProviderFailure> {
        let recorded = self
            .requests
            .lock()
            .map(|mut requests| requests.push(inputs.to_vec()))
            .map_err(|_| ProviderError::Internal);
        let success = match recorded {
            Ok(()) => self
                .scripts
                .lock()
                .map_err(|_| ProviderError::Internal)
                .and_then(|mut scripts| match scripts.pop_front() {
                    Some(outcome) => outcome,
                    None => Err(ProviderError::Exhausted),
                }),
            Err(error) => Err(error),
        };
        match success {
            Ok(success) => Ok(EmbeddingResponse {
                vectors: inputs
                    .iter()
                    .map(|input| deterministic_vector(input, self.dimensions))
                    .collect(),
                input_tokens: success.input_tokens,
            }),
            Err(error) => Err(ProviderFailure::from(error)),
        }
    }
}

impl EmbeddingProvider for ScriptedEmbeddingProvider {
    fn identity(&self) -> EmbeddingIdentity {
        EmbeddingIdentity {
            provider: "scripted_fake".to_owned(),
            model: "fake_default_v1".to_owned(),
            dimensions: self.dimensions,
            prompt_version: "none.v1".to_owned(),
        }
    }

    fn embed(
        &self,
        inputs: Vec<String>,
    ) -> impl Future<Output = Result<EmbeddingResponse, ProviderFailure>> + Send {
        ready(self.record_and_pop(&inputs))
    }
}

/// Derives one deterministic pseudo-vector from the SHA-256 of the input.
///
/// Digest bytes map linearly onto `[-1.0, 1.0]`; when the declared
/// dimensionality exceeds one digest, chained counter blocks extend the
/// stream, so identical inputs always yield identical vectors on every
/// instance and every call.
fn deterministic_vector(input: &str, dimensions: u16) -> Vec<f32> {
    let wanted = usize::from(dimensions);
    let mut vector = Vec::with_capacity(wanted);
    let mut block = 0_u32;
    while vector.len() < wanted {
        let mut hasher = Sha256::new();
        hasher.update(input.as_bytes());
        hasher.update(block.to_le_bytes());
        for byte in hasher.finalize() {
            if vector.len() == wanted {
                break;
            }
            vector.push((f32::from(byte) / 255.0) * 2.0 - 1.0);
        }
        block = block.saturating_add(1);
    }
    vector
}

/// Supplied-context characters per estimated input token.
const CHARACTERS_PER_TOKEN: usize = 4;

/// Wraps any embeddings provider with the shared rate limiter and durable
/// budget ledger.
///
/// Composition mirrors [`crate::ControlledProvider`]: admission is spaced by
/// the limiter; spend is refused before the call using a conservative
/// characters-per-token projection with zero output tokens, which is recorded
/// before the request and corrected after it, keyed by the embeddings purpose and
/// the inner identity's provider string. A failed usage record never discards a valid response;
/// it is logged with bounded fields only.
#[derive(Debug)]
pub struct ControlledEmbeddings<P> {
    inner: P,
    limiter: Arc<RateLimiter>,
    ledger: BudgetLedger,
    limits: BudgetLimits,
    prices: TokenPrices,
}

impl<P> ControlledEmbeddings<P> {
    /// Composes the controls around one inner embeddings provider.
    #[must_use]
    pub fn new(
        inner: P,
        limiter: Arc<RateLimiter>,
        ledger: BudgetLedger,
        limits: BudgetLimits,
        prices: TokenPrices,
    ) -> Self {
        Self {
            inner,
            limiter,
            ledger: ledger.for_embeddings(),
            limits,
            prices,
        }
    }
}

pub(crate) fn projected_input_tokens(inputs: &[String]) -> u64 {
    let characters = inputs.iter().fold(0_usize, |total, input| {
        total.saturating_add(input.chars().count())
    });
    u64::try_from(characters.div_ceil(CHARACTERS_PER_TOKEN)).unwrap_or(u64::MAX)
}

impl<P: EmbeddingProvider> EmbeddingProvider for ControlledEmbeddings<P> {
    fn identity(&self) -> EmbeddingIdentity {
        self.inner.identity()
    }

    async fn embed(&self, mut inputs: Vec<String>) -> Result<EmbeddingResponse, ProviderFailure> {
        let per_request = self.inner.inputs_per_request().max(1);
        let mut combined = EmbeddingResponse {
            vectors: Vec::with_capacity(inputs.len()),
            input_tokens: 0,
        };
        while !inputs.is_empty() {
            let rest = inputs.split_off(per_request.min(inputs.len()));
            let response = self.request(inputs).await?;
            combined.vectors.extend(response.vectors);
            combined.input_tokens = combined.input_tokens.saturating_add(response.input_tokens);
            inputs = rest;
        }
        Ok(combined)
    }
}

impl<P: EmbeddingProvider> ControlledEmbeddings<P> {
    /// Admits, sends and accounts one request.
    async fn request(&self, inputs: Vec<String>) -> Result<EmbeddingResponse, ProviderFailure> {
        self.limiter.admit().await;
        let identity = self.inner.identity();
        let projected = ProviderUsage {
            input_tokens: projected_input_tokens(&inputs),
            output_tokens: 0,
        };
        let admitted = self
            .ledger
            .admit(
                &identity.provider,
                &identity.model,
                projected,
                &self.prices,
                &self.limits,
            )
            .await;
        let usage_id = match admitted {
            Ok(usage_id) => usage_id,
            Err(error) => {
                tracing::info!(
                    operation = "embeddings_call",
                    provider = %identity.provider,
                    model = %identity.model,
                    outcome = "refused",
                    failure_class = ProviderFailureClass::BudgetExhausted.as_str()
                );
                return Err(budget_failure(&error));
            }
        };
        let started = std::time::Instant::now();
        let outcome = self.inner.embed(inputs).await;
        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        match &outcome {
            Ok(response) => tracing::info!(
                operation = "embeddings_call",
                provider = %identity.provider,
                model = %identity.model,
                outcome = "accepted",
                vectors = response.vectors.len(),
                input_tokens = response.input_tokens,
                duration_ms
            ),
            Err(failure) => tracing::info!(
                operation = "embeddings_call",
                provider = %identity.provider,
                model = %identity.model,
                outcome = "failed",
                failure_class = failure.class.as_str(),
                http_status = failure.http_status,
                duration_ms
            ),
        }
        let used = outcome.as_ref().map(|response| ProviderUsage {
            input_tokens: response.input_tokens,
            output_tokens: 0,
        });
        if self
            .ledger
            .settle(usage_id, used, &self.prices)
            .await
            .is_err()
        {
            tracing::warn!(
                operation = "embeddings_call",
                outcome = "usage_record_failed",
                provider = %identity.provider,
                model = %identity.model
            );
        }
        outcome
    }
}

fn budget_failure(error: &BudgetError) -> ProviderFailure {
    match error {
        // One batch holds several texts, so a batch that never fits says nothing about one of them.
        BudgetError::Exhausted(ceiling) | BudgetError::NeverFits(ceiling) => ProviderFailure {
            error: ProviderError::BudgetExhausted,
            class: ProviderFailureClass::BudgetExhausted,
            http_status: None,
            ceiling: Some(*ceiling),
            usage: None,
        },
        // The ledger shares the analysis database; treat unavailability as a
        // retryable transport condition rather than losing the run.
        BudgetError::Query(_) => ProviderFailure {
            error: ProviderError::Transient,
            class: ProviderFailureClass::Unclassified,
            http_status: None,
            ceiling: None,
            usage: None,
        },
        BudgetError::Overflow => ProviderFailure {
            error: ProviderError::Permanent,
            class: ProviderFailureClass::Unclassified,
            http_status: None,
            ceiling: None,
            usage: None,
        },
    }
}
