use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::text_rules::{OwnTexts, POINT_CHARACTERS, SUMMARY_CHARACTERS, Script};
use crate::{PreparedContext, TextFault};

/// Strict version-one article analysis.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct ArticleAnalysis {
    /// Human-readable source-grounded summary.
    #[schemars(length(min = 1, max = SUMMARY_CHARACTERS))]
    pub summary: String,
    /// Ordered source-grounded key points.
    #[schemars(length(min = 1, max = 10))]
    pub key_points: Vec<KeyPoint>,
}

/// One source-grounded article key point.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct KeyPoint {
    /// Human-readable key point text.
    #[schemars(length(min = 1, max = POINT_CHARACTERS))]
    pub text: String,
    /// Unique zero-based indexes into the supplied Document IR blocks.
    #[schemars(length(min = 1, max = 8))]
    pub source_block_indexes: Vec<u32>,
}

/// Safe article validation failure class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ArticleValidationError {
    /// The canonical generated schema could not be compiled.
    #[error("the article schema could not be compiled")]
    SchemaDefinition,
    /// Provider JSON does not satisfy the generated schema.
    #[error("the article response failed structural validation")]
    Structural,
    /// A structurally valid value could not be decoded.
    #[error("the article response could not be decoded")]
    Decode,
    /// A citation is duplicate or not present in provider-visible context.
    #[error("the article response contains an invalid citation")]
    Citation,
    /// A text of the model breaks a rule for its own texts.
    #[error("the article response has a text that breaks a rule")]
    Text(TextFault),
}

/// Generates the canonical version-one article JSON Schema.
///
/// # Errors
///
/// Returns [`ArticleValidationError::SchemaDefinition`] when serialization fails.
pub fn article_analysis_schema() -> Result<serde_json::Value, ArticleValidationError> {
    serde_json::to_value(schemars::schema_for!(ArticleAnalysis))
        .map_err(|_| ArticleValidationError::SchemaDefinition)
}

/// Parses a provider JSON value into the typed article result.
///
/// # Errors
///
/// Returns [`ArticleValidationError`] when schema compilation, structural validation, or typed
/// decoding fails.
pub fn validate_article_json(
    value: &serde_json::Value,
) -> Result<ArticleAnalysis, ArticleValidationError> {
    let schema = article_analysis_schema()?;
    let validator = jsonschema::options()
        .should_validate_formats(true)
        .build(&schema)
        .map_err(|_| ArticleValidationError::SchemaDefinition)?;
    validator
        .validate(value)
        .map_err(|_| ArticleValidationError::Structural)?;
    serde_json::from_value(value.clone()).map_err(|_| ArticleValidationError::Decode)
}

/// Applies citation checks after structural validation.
///
/// # Errors
///
/// Returns [`ArticleValidationError`] when a citation is duplicated, omitted, or absent.
pub fn validate_article_citations(
    article: &ArticleAnalysis,
    context: &PreparedContext,
) -> Result<(), ArticleValidationError> {
    for point in &article.key_points {
        let mut seen = Vec::with_capacity(point.source_block_indexes.len());
        for &index in &point.source_block_indexes {
            if seen.contains(&index) || !context.included_block_indexes.contains(&index) {
                return Err(ArticleValidationError::Citation);
            }
            seen.push(index);
        }
    }
    Ok(())
}

/// Applies the rules for the own texts of the model after structural validation.
///
/// # Errors
///
/// Returns [`ArticleValidationError::Text`] with the rule that a text breaks.
pub fn validate_article_texts(
    article: &ArticleAnalysis,
    context: &PreparedContext,
) -> Result<(), ArticleValidationError> {
    let points = article.key_points.iter();
    OwnTexts {
        script: Script::of_source(&context.prose()),
        summary: Some((&article.summary, SUMMARY_CHARACTERS)),
        points: points
            .map(|point| (point.text.as_str(), POINT_CHARACTERS))
            .collect(),
        names: Vec::new(),
    }
    .check()
    .map_err(ArticleValidationError::Text)
}
