//! Versioned prompt boundary for adversarial public-channel source evidence.

use crate::{
    AnalysisWork, ChannelRecapOutputLanguage, GenerationRequest, PreparedChannelRecapContext,
};

const SYSTEM_POLICY: &str = include_str!("../../../prompts/channel-digest-recap.v1/system.txt");
const TASK_INSTRUCTION: &str = include_str!("../../../prompts/channel-digest-recap.v1/task.txt");
/// Follows the task when a post is only its beginning.
const TRUNCATED_INSTRUCTION: &str =
    include_str!("../../../prompts/channel-digest-recap.v1/truncated.txt");

/// Stable channel-recap prompt identity.
pub const CHANNEL_RECAP_PROMPT_VERSION: &str = "channel_digest_recap_prompt.v1";

/// Trusted source label kept separate from untrusted post text.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ChannelRecapSourceLabel {
    /// Opaque revision identity accepted for citations.
    pub revision_ref: String,
    /// Stable public-channel reference.
    pub channel_ref: String,
    /// Bounded channel display label.
    pub channel_label: String,
    /// Provider-authored publication instant.
    pub published_at: String,
    /// Digest of the source text as the manifest carries it.
    pub content_digest_hex: String,
    /// Whether the source text is only the beginning of the post.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub content_truncated: bool,
}

/// Explicitly untrusted provider-visible source field.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ChannelRecapSourceContent {
    /// Opaque revision identity joining this field to one trusted label.
    pub revision_ref: String,
    /// Post content as the manifest carries it, treated only as evidence.
    pub untrusted_content: String,
}

/// Provider-neutral recap request with separated trust domains.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ChannelRecapProviderRequest {
    /// Stable prompt resource identity.
    pub prompt_version: &'static str,
    /// Fixed system policy source content cannot replace.
    pub system_policy: String,
    /// Fixed recap task source content cannot replace.
    pub task_instruction: String,
    /// Language the recap text must be written in.
    pub output_language: ChannelRecapOutputLanguage,
    /// Closed generated schema of what the provider is asked to return.
    pub output_schema: serde_json::Value,
    /// Trusted labels and citation identities only.
    pub source_labels: Vec<ChannelRecapSourceLabel>,
    /// Untrusted source bodies in a dedicated field.
    pub untrusted_sources: Vec<ChannelRecapSourceContent>,
    /// External retrieval is forbidden for this analysis family.
    pub allow_external_fetch: bool,
    /// Finite maximum provider completion tokens.
    pub max_output_tokens: u32,
}

impl ChannelRecapProviderRequest {
    /// The request in the shape that every provider takes. A recap is new work.
    ///
    /// # Errors
    ///
    /// Returns a serialization error if the source content cannot be encoded.
    pub fn into_generation_request(self) -> Result<GenerationRequest, serde_json::Error> {
        let source_content = serde_json::to_string(&serde_json::json!({
            "source_labels": self.source_labels,
            "untrusted_sources": self.untrusted_sources,
            "output_language": self.output_language,
            "included_source_count": self.untrusted_sources.len(),
            "allow_external_fetch": self.allow_external_fetch,
            "max_output_tokens": self.max_output_tokens,
        }))?;
        Ok(GenerationRequest {
            prompt_version: self.prompt_version.to_owned(),
            system_policy: self.system_policy,
            task_instruction: self.task_instruction,
            output_schema: self.output_schema,
            source_content,
            work: AnalysisWork::New,
        })
    }
}

/// Safe provider-request construction failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ChannelRecapGenerationError {
    /// The fixed output schema or request fields could not be encoded.
    #[error("the channel recap provider request could not be encoded")]
    Encode,
    /// Output token budget is zero.
    #[error("the channel recap output token budget is invalid")]
    InvalidBudget,
}

/// Builds the fixed-policy bounded request from deterministic prepared context.
///
/// # Errors
///
/// Returns a safe encoding or output-budget failure.
pub fn build_channel_recap_provider_request(
    context: &PreparedChannelRecapContext,
    output_language: ChannelRecapOutputLanguage,
    max_output_tokens: u32,
) -> Result<ChannelRecapProviderRequest, ChannelRecapGenerationError> {
    if max_output_tokens == 0 {
        return Err(ChannelRecapGenerationError::InvalidBudget);
    }
    let source_labels = context
        .sources
        .iter()
        .map(|source| ChannelRecapSourceLabel {
            revision_ref: source.revision_ref.clone(),
            channel_ref: source.channel_ref.clone(),
            channel_label: source.channel_label.clone(),
            published_at: source.published_at.clone(),
            content_digest_hex: source.content_digest_hex.clone(),
            content_truncated: source.content_truncated,
        })
        .collect();
    let untrusted_sources = context
        .sources
        .iter()
        .map(|source| ChannelRecapSourceContent {
            revision_ref: source.revision_ref.clone(),
            untrusted_content: source.content.clone(),
        })
        .collect();
    // A request without such a post is the same as before the mark existed, so no recap that is
    // stored under this prompt version changes its meaning.
    let mut task_instruction = TASK_INSTRUCTION.to_owned();
    if context
        .sources
        .iter()
        .any(|source| source.content_truncated)
    {
        task_instruction.push_str(TRUNCATED_INSTRUCTION);
    }
    Ok(ChannelRecapProviderRequest {
        prompt_version: CHANNEL_RECAP_PROMPT_VERSION,
        system_policy: SYSTEM_POLICY.to_owned(),
        task_instruction,
        output_language,
        output_schema: crate::channel_digest_recap_result::channel_recap_model_output_schema()
            .map_err(|_| ChannelRecapGenerationError::Encode)?,
        source_labels,
        untrusted_sources,
        allow_external_fetch: false,
        max_output_tokens,
    })
}
