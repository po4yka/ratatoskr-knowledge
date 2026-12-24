//! The one real embeddings adapter: `OpenRouter`, `OpenAI` and Gemini over HTTPS.
//!
//! `OpenRouter` and `OpenAI` speak the same `/embeddings` protocol. Gemini is called through its own
//! `embedContent` method, with one text for each request, because `gemini-embedding-2` answers
//! several inputs of one request with one aggregated vector. Every call has a deadline, a response
//! byte cap and a bounded retry of transient faults. The credential goes only into a header.

use std::time::Duration;

use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::embeddings::projected_input_tokens;
use crate::{
    EmbeddingIdentity, EmbeddingProvider, EmbeddingResponse, ProviderError, ProviderFailure,
    ProviderFailureClass, ProviderSecret, RetryPolicy, classify_error,
};

/// The inputs of one `/embeddings` request. One vector of 1536 numbers is about 35 KB of JSON, so
/// this keeps a response below the default response cap of 1 MiB.
const INPUTS_PER_REQUEST: usize = 16;

/// The embeddings providers that Knowledge can call. Exactly one is active in a process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EmbeddingsBackend {
    /// `OpenAI`, `/embeddings`.
    OpenAi,
    /// `OpenRouter`, `/embeddings`.
    OpenRouter,
    /// Google Gemini, `models/{model}:embedContent`.
    Gemini,
}

impl EmbeddingsBackend {
    /// Parses the configured name.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        [Self::OpenAi, Self::OpenRouter, Self::Gemini]
            .into_iter()
            .find(|backend| backend.as_str() == name)
    }

    /// The configured name, which is also the provider in the identity of every vector.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::OpenRouter => "openrouter",
            Self::Gemini => "gemini",
        }
    }

    /// The documented API root of the provider.
    #[must_use]
    pub const fn default_base_url(self) -> &'static str {
        match self {
            Self::OpenAi => "https://api.openai.com/v1",
            Self::OpenRouter => "https://openrouter.ai/api/v1",
            Self::Gemini => "https://generativelanguage.googleapis.com/v1beta",
        }
    }

    fn endpoint(self, base_url: &str, model: &str) -> String {
        let root = base_url.trim_end_matches('/');
        match self {
            Self::OpenAi | Self::OpenRouter => format!("{root}/embeddings"),
            Self::Gemini => format!("{root}/models/{model}:embedContent"),
        }
    }

    fn credential_header(self, credential: &ProviderSecret) -> Option<(HeaderName, HeaderValue)> {
        let secret = credential.expose_secret();
        let (name, value) = match self {
            Self::OpenAi | Self::OpenRouter => (AUTHORIZATION, format!("Bearer {secret}")),
            Self::Gemini => (HeaderName::from_static("x-goog-api-key"), secret.to_owned()),
        };
        let mut value = HeaderValue::from_str(&value).ok()?;
        value.set_sensitive(true);
        Some((name, value))
    }

    fn request_body(self, model: &str, dimensions: u16, inputs: &[String]) -> Value {
        match self {
            Self::OpenAi | Self::OpenRouter => json!({
                "model": model,
                "input": inputs,
                "dimensions": dimensions,
                "encoding_format": "float",
            }),
            Self::Gemini => json!({
                "content": {
                    "parts": inputs.iter().map(|text| json!({"text": text})).collect::<Vec<_>>(),
                },
                "output_dimensionality": dimensions,
            }),
        }
    }
}

/// Settings or transport that cannot make an adapter. No variant holds content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum EmbeddingsWireError {
    /// The success envelope is not the documented shape.
    #[error("the embeddings envelope does not match the documented shape")]
    EnvelopeShape,
    /// The base URL is not HTTPS and not a loopback host.
    #[error("the embeddings base URL is invalid")]
    BaseUrlInvalid,
    /// The credential cannot be a header value.
    #[error("the embeddings credential is not a valid header value")]
    CredentialInvalid,
    /// The bounded HTTP client could not be built.
    #[error("the embeddings transport could not be initialized")]
    TransportInit,
}

/// Adapter settings; the credential reaches only the credential header.
#[derive(Debug, Clone)]
pub struct EmbeddingsSettings {
    /// The provider to call.
    pub backend: EmbeddingsBackend,
    /// API root, for example `https://api.openai.com/v1`.
    pub base_url: String,
    /// Concrete upstream embeddings model id.
    pub model: String,
    /// Credential that redacts itself everywhere but the header.
    pub credential: ProviderSecret,
    /// Vector dimensionality requested from the provider and enforced on every response.
    pub dimensions: u16,
    /// Reviewed prompt-version label recorded with every produced vector.
    pub prompt_version: String,
    /// Input bound refused before any transport call.
    pub max_input_characters: usize,
    /// Response byte cap enforced during streaming reads.
    pub response_byte_cap: usize,
    /// Per-try deadline covering request and response.
    pub call_deadline: Duration,
    /// Connection establishment deadline.
    pub connect_timeout: Duration,
    /// Bounded transient-failure retry policy.
    pub retry: RetryPolicy,
}

/// The real embeddings adapter over one configured backend.
#[derive(Debug)]
pub struct HttpEmbeddings {
    backend: EmbeddingsBackend,
    endpoint: String,
    model: String,
    dimensions: u16,
    prompt_version: String,
    max_input_characters: usize,
    response_byte_cap: usize,
    call_deadline: Duration,
    retry: RetryPolicy,
    client: reqwest::Client,
}

impl HttpEmbeddings {
    /// Validates settings and builds the bounded HTTP client.
    ///
    /// # Errors
    ///
    /// Returns [`EmbeddingsWireError::BaseUrlInvalid`] for a non-HTTPS base URL whose host is not
    /// loopback, [`EmbeddingsWireError::CredentialInvalid`] for a credential that is not a header
    /// value, and [`EmbeddingsWireError::TransportInit`] when the client cannot be built.
    pub fn new(settings: EmbeddingsSettings) -> Result<Self, EmbeddingsWireError> {
        let parsed = reqwest::Url::parse(&settings.base_url)
            .map_err(|_| EmbeddingsWireError::BaseUrlInvalid)?;
        let loopback_host = parsed
            .host_str()
            .is_some_and(|host| host == "localhost" || host == "127.0.0.1" || host == "[::1]");
        if parsed.scheme() != "https" && !loopback_host {
            return Err(EmbeddingsWireError::BaseUrlInvalid);
        }
        let (name, value) = settings
            .backend
            .credential_header(&settings.credential)
            .ok_or(EmbeddingsWireError::CredentialInvalid)?;
        let client = crate::http_client::client_builder()
            .default_headers(HeaderMap::from_iter([(name, value)]))
            .connect_timeout(settings.connect_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| EmbeddingsWireError::TransportInit)?;
        Ok(Self {
            endpoint: settings
                .backend
                .endpoint(&settings.base_url, &settings.model),
            backend: settings.backend,
            model: settings.model,
            dimensions: settings.dimensions,
            prompt_version: settings.prompt_version,
            max_input_characters: settings.max_input_characters,
            response_byte_cap: settings.response_byte_cap,
            call_deadline: settings.call_deadline,
            retry: settings.retry,
            client,
        })
    }

    async fn try_once(
        &self,
        body: &Value,
        inputs: &[String],
    ) -> Result<EmbeddingResponse, ProviderFailure> {
        let response = self
            .client
            .post(&self.endpoint)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .timeout(self.call_deadline)
            .send()
            .await;
        let response = match response {
            Ok(response) => response,
            Err(error) if error.is_timeout() => return Err(timeout_failure()),
            Err(_) => return Err(network_failure()),
        };
        let status = response.status();
        if !status.is_success() {
            return Err(classify_error(status.as_u16()));
        }
        let bytes = read_capped(response, self.response_byte_cap).await?;
        self.parse(&bytes, inputs).map_err(|_| ProviderFailure {
            http_status: Some(status.as_u16()),
            ..invalid_request()
        })
    }

    /// Checks the number, the order and the dimensions of the vectors against the request.
    fn parse(
        &self,
        bytes: &[u8],
        inputs: &[String],
    ) -> Result<EmbeddingResponse, EmbeddingsWireError> {
        let (vectors, input_tokens) = match self.backend {
            EmbeddingsBackend::OpenAi | EmbeddingsBackend::OpenRouter => parse_openai(bytes)?,
            EmbeddingsBackend::Gemini => parse_gemini(bytes)?,
        };
        let dimensions = usize::from(self.dimensions);
        if vectors.len() != inputs.len() || vectors.iter().any(|vector| vector.len() != dimensions)
        {
            return Err(EmbeddingsWireError::EnvelopeShape);
        }
        Ok(EmbeddingResponse {
            vectors,
            // The usage is optional in the documented answers of `OpenRouter` and Gemini. Without it
            // the call is charged by the estimate that also admitted it.
            input_tokens: input_tokens.unwrap_or_else(|| projected_input_tokens(inputs)),
        })
    }
}

type Parsed = (Vec<Vec<f32>>, Option<u64>);

#[derive(Deserialize)]
struct OpenAiEnvelope {
    data: Vec<OpenAiEntry>,
    usage: Option<OpenAiUsage>,
}

#[derive(Deserialize)]
struct OpenAiEntry {
    index: usize,
    embedding: Vec<f32>,
}

#[derive(Deserialize)]
struct OpenAiUsage {
    prompt_tokens: u64,
}

fn parse_openai(bytes: &[u8]) -> Result<Parsed, EmbeddingsWireError> {
    let envelope: OpenAiEnvelope =
        serde_json::from_slice(bytes).map_err(|_| EmbeddingsWireError::EnvelopeShape)?;
    let mut vectors = Vec::with_capacity(envelope.data.len());
    for (position, entry) in envelope.data.into_iter().enumerate() {
        if entry.index != position {
            return Err(EmbeddingsWireError::EnvelopeShape);
        }
        vectors.push(entry.embedding);
    }
    Ok((vectors, envelope.usage.map(|usage| usage.prompt_tokens)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiEnvelope {
    embedding: GeminiEmbedding,
    usage_metadata: Option<GeminiUsage>,
}

#[derive(Deserialize)]
struct GeminiEmbedding {
    values: Vec<f32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiUsage {
    prompt_token_count: Option<u64>,
}

fn parse_gemini(bytes: &[u8]) -> Result<Parsed, EmbeddingsWireError> {
    let envelope: GeminiEnvelope =
        serde_json::from_slice(bytes).map_err(|_| EmbeddingsWireError::EnvelopeShape)?;
    let vector = unit_length(envelope.embedding.values)?;
    let tokens = envelope
        .usage_metadata
        .and_then(|usage| usage.prompt_token_count);
    Ok((vec![vector], tokens))
}

/// Scales a vector to length 1. `gemini-embedding-001` does not do it for fewer than 3072
/// dimensions; for `gemini-embedding-2` this changes nothing but the last digits.
fn unit_length(mut vector: Vec<f32>) -> Result<Vec<f32>, EmbeddingsWireError> {
    let length = vector.iter().map(|value| value * value).sum::<f32>().sqrt();
    if !length.is_normal() {
        return Err(EmbeddingsWireError::EnvelopeShape);
    }
    for value in &mut vector {
        *value /= length;
    }
    Ok(vector)
}

impl EmbeddingProvider for HttpEmbeddings {
    fn identity(&self) -> EmbeddingIdentity {
        EmbeddingIdentity {
            provider: self.backend.as_str().to_owned(),
            model: self.model.clone(),
            dimensions: self.dimensions,
            prompt_version: self.prompt_version.clone(),
        }
    }

    fn inputs_per_request(&self) -> usize {
        match self.backend {
            EmbeddingsBackend::OpenAi | EmbeddingsBackend::OpenRouter => INPUTS_PER_REQUEST,
            EmbeddingsBackend::Gemini => 1,
        }
    }

    async fn embed(&self, inputs: Vec<String>) -> Result<EmbeddingResponse, ProviderFailure> {
        let oversized_input = inputs
            .iter()
            .any(|input| input.chars().count() > self.max_input_characters);
        if oversized_input || inputs.len() > self.inputs_per_request() {
            return Err(invalid_request());
        }
        let body = self
            .backend
            .request_body(&self.model, self.dimensions, &inputs);
        let mut try_index = 0_u32;
        loop {
            match self.try_once(&body, &inputs).await {
                Ok(response) => return Ok(response),
                Err(failure) => {
                    let retryable = matches!(
                        failure.class,
                        ProviderFailureClass::Network
                            | ProviderFailureClass::RateLimited
                            | ProviderFailureClass::ServerError
                    );
                    if !retryable || try_index + 1 >= self.retry.max_tries {
                        return Err(failure);
                    }
                    let delay = jittered_backoff(&self.retry, try_index);
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    try_index += 1;
                }
            }
        }
    }
}

async fn read_capped(
    mut response: reqwest::Response,
    byte_cap: usize,
) -> Result<Vec<u8>, ProviderFailure> {
    let mut bytes = Vec::new();
    loop {
        let chunk = match response.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => return Ok(bytes),
            Err(error) if error.is_timeout() => return Err(timeout_failure()),
            Err(_) => return Err(network_failure()),
        };
        if bytes.len().saturating_add(chunk.len()) > byte_cap {
            return Err(ProviderFailure {
                error: ProviderError::Permanent,
                class: ProviderFailureClass::SizeLimit,
                http_status: None,
            });
        }
        bytes.extend_from_slice(&chunk);
    }
}

const fn invalid_request() -> ProviderFailure {
    ProviderFailure {
        error: ProviderError::Permanent,
        class: ProviderFailureClass::RequestInvalid,
        http_status: None,
    }
}

const fn timeout_failure() -> ProviderFailure {
    ProviderFailure {
        error: ProviderError::Transient,
        class: ProviderFailureClass::Timeout,
        http_status: None,
    }
}

const fn network_failure() -> ProviderFailure {
    ProviderFailure {
        error: ProviderError::Transient,
        class: ProviderFailureClass::Network,
        http_status: None,
    }
}

fn jittered_backoff(policy: &RetryPolicy, try_index: u32) -> Duration {
    if policy.base_delay_ms == 0 {
        return Duration::ZERO;
    }
    let exponent = try_index.min(16);
    let ceiling = policy
        .base_delay_ms
        .saturating_mul(1_u64 << exponent)
        .min(policy.max_delay_ms.max(policy.base_delay_ms));
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or_default(|elapsed| u64::from(elapsed.subsec_nanos()));
    let random = std::collections::hash_map::RandomState::new();
    let mut hasher = std::hash::BuildHasher::build_hasher(&random);
    std::hash::Hasher::write_u32(&mut hasher, try_index);
    std::hash::Hasher::write_u64(&mut hasher, nanos);
    Duration::from_millis(std::hash::Hasher::finish(&hasher) % (ceiling + 1))
}
