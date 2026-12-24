//! Configuration of the embeddings provider (`RATATOSKR__PROVIDER__EMBEDDINGS__*`).

use serde::Serialize;

use crate::config::{
    ConfigError, EMBEDDING_STORAGE_DIMENSIONS, parse_nonnegative, parse_positive, required_price,
    validate_base_url, validate_model_id,
};
use crate::{EmbeddingsBackend, ProviderSecret};

const PROVIDER_KEY: &str = "RATATOSKR__PROVIDER__EMBEDDINGS__PROVIDER";

#[derive(Debug, Clone, Serialize)]
/// Environment-derived settings of the one active embeddings provider.
pub struct EmbeddingsProviderConfig {
    /// The active provider.
    pub backend: EmbeddingsBackend,
    /// Credential that redacts itself everywhere but the credential header.
    pub api_key: ProviderSecret,
    /// Concrete upstream embeddings model id.
    pub model: String,
    /// API root URL; HTTPS or loopback plain text only.
    pub base_url: String,
    /// Vector dimensionality; must equal [`EMBEDDING_STORAGE_DIMENSIONS`].
    pub dimensions: i32,
    /// Opaque reviewed label recorded with every embedding row.
    pub prompt_version: String,
    /// Input-token price in micro-US dollars per million tokens.
    pub input_micro_usd_per_mtoken: u64,
}

/// Applies one `RATATOSKR__PROVIDER__EMBEDDINGS__*` entry.
pub(crate) fn apply_embeddings_entry(
    draft: &mut EmbeddingsProviderDraft,
    key: &str,
    value: &str,
) -> Result<(), ConfigError> {
    match key {
        PROVIDER_KEY => {
            draft.backend =
                Some(EmbeddingsBackend::parse(value).ok_or_else(|| {
                    ConfigError::new(key, "must be openai, openrouter or gemini")
                })?);
        }
        "RATATOSKR__PROVIDER__EMBEDDINGS__API_KEY" => {
            if value.is_empty() {
                return Err(ConfigError::new(key, "must be a non-empty credential"));
            }
            draft.api_key = Some(value.to_owned());
        }
        "RATATOSKR__PROVIDER__EMBEDDINGS__MODEL" => {
            validate_model_id(key, value)?;
            draft.model = Some(value.to_owned());
        }
        "RATATOSKR__PROVIDER__EMBEDDINGS__BASE_URL" => {
            draft.base_url = Some(value.to_owned());
        }
        "RATATOSKR__PROVIDER__EMBEDDINGS__DIMENSIONS" => {
            draft.dimensions = Some(parse_positive(key, value)?);
        }
        "RATATOSKR__PROVIDER__EMBEDDINGS__PROMPT_VERSION" => {
            if value.is_empty() {
                return Err(ConfigError::new(key, "must be a non-empty label"));
            }
            draft.prompt_version = Some(value.to_owned());
        }
        "RATATOSKR__PROVIDER__EMBEDDINGS__INPUT_MICRO_USD_PER_MTOKEN" => {
            draft.input_price = Some(parse_nonnegative(key, value)?);
        }
        _ => return Err(ConfigError::new(key, "is not recognized")),
    }
    Ok(())
}

#[derive(Debug, Default)]
/// The entries seen so far; [`Self::finish`] checks them together.
pub(crate) struct EmbeddingsProviderDraft {
    backend: Option<EmbeddingsBackend>,
    api_key: Option<String>,
    model: Option<String>,
    base_url: Option<String>,
    dimensions: Option<i32>,
    prompt_version: Option<String>,
    input_price: Option<u64>,
}

impl EmbeddingsProviderDraft {
    /// Builds the configuration; without a credential there is none.
    pub(crate) fn finish(self) -> Result<Option<EmbeddingsProviderConfig>, ConfigError> {
        const DIMENSIONS_KEY: &str = "RATATOSKR__PROVIDER__EMBEDDINGS__DIMENSIONS";
        let dimensions = self.dimensions.unwrap_or(EMBEDDING_STORAGE_DIMENSIONS);
        if dimensions != EMBEDDING_STORAGE_DIMENSIONS {
            return Err(ConfigError::new(
                DIMENSIONS_KEY,
                "must equal the storage dimensionality",
            ));
        }
        let Some(api_key) = self.api_key else {
            return Ok(None);
        };
        let Some(backend) = self.backend else {
            return Err(ConfigError::new(
                PROVIDER_KEY,
                "is required when an API key is configured",
            ));
        };
        let Some(model) = self.model else {
            return Err(ConfigError::new(
                "RATATOSKR__PROVIDER__EMBEDDINGS__MODEL",
                "is required when an API key is configured",
            ));
        };
        // The Gemini model id is a part of the request path.
        if backend == EmbeddingsBackend::Gemini
            && !model
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-._".contains(&byte))
        {
            return Err(ConfigError::new(
                "RATATOSKR__PROVIDER__EMBEDDINGS__MODEL",
                "must be a Gemini model id without a prefix, such as gemini-embedding-2",
            ));
        }
        let base_url = self
            .base_url
            .unwrap_or_else(|| backend.default_base_url().to_owned());
        validate_base_url("RATATOSKR__PROVIDER__EMBEDDINGS__BASE_URL", &base_url)?;
        let prompt_version = self.prompt_version.unwrap_or_else(|| "none.v1".to_owned());
        Ok(Some(EmbeddingsProviderConfig {
            backend,
            api_key: ProviderSecret::new(api_key),
            model,
            base_url,
            dimensions,
            prompt_version,
            input_micro_usd_per_mtoken: required_price(
                "RATATOSKR__PROVIDER__EMBEDDINGS__INPUT_MICRO_USD_PER_MTOKEN",
                self.input_price,
            )?,
        }))
    }
}
