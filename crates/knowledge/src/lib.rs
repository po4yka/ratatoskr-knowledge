#![forbid(unsafe_code)]
#![deny(missing_docs)]

//! Durable first-slice article analysis for Ratatoskr Knowledge.

mod analysis_read;
mod analysis_work;
mod analyzed_document;
mod archive_context;
mod archive_events;
mod archive_repair;
mod article;
mod blob_registry;
mod blob_store;
mod block_text;
mod budget;
mod capture_operation;
mod channel_digest_recap;
mod channel_digest_recap_context;
mod channel_digest_recap_evaluation;
mod channel_digest_recap_fact;
mod channel_digest_recap_pipeline;
mod channel_digest_recap_prompt;
mod channel_digest_recap_result;
mod channel_digest_recap_store;
mod chunking;
mod config;
mod config_api;
mod config_embeddings;
mod config_ingest;
mod config_questions;
mod config_recap;
mod context;
mod controlled;
mod database;
mod deferred;
mod deletion;
mod deletion_ack;
mod deletion_audit;
mod deletion_blobs;
mod deletion_questions;
mod deletion_recap;
mod deletion_repeats;
mod deletion_state;
mod deterministic_provider;
mod document_intake;
mod embedding_http;
mod embeddings;
mod evaluation;
mod event_outbox;
mod family_analysis;
mod family_pipeline;
mod github_readme;
mod http_client;
mod indexer;
mod library_removal;
mod model_usage;
mod note_analysis;
mod notes_inbox;
mod notification;
mod nul_text;
mod openrouter;
mod passages;
mod pipeline;
mod prompt_rules;
mod provider;
mod provider_secret;
mod question_evaluation;
mod questions;
mod rate_limit;
mod reanalysis;
mod reindex;
mod removed_sources;
mod repeat_runs;
mod repository_analysis;
mod result_reader_secret;
mod run_driver;
mod run_lock;
mod runs;
pub mod search;
mod social_removal;
mod source_analysis;
mod source_inbox;
mod stored_time;
mod strict_schema;
mod telemetry;
mod text_rules;
mod user_content;

#[cfg(feature = "test-support")]
pub mod test_support;

pub use analysis_read::{
    AnalysisReadError, AnalysisView, Citation, DOCUMENT_PAGE_BYTES, DocumentEntry, DocumentPage,
    read_analysis, read_analysis_document,
};
pub use analysis_work::AnalysisWork;
pub use archive_context::{
    ARCHIVE_CONTEXT_CHARACTERS, ArchiveContext, archive_context, archive_context_version,
};
pub use archive_events::{ArchiveEventAdmission, ArchiveEventConsumer, ArchiveEventError};
pub use article::{
    ArticleAnalysis, ArticleValidationError, KeyPoint, article_analysis_schema,
    validate_article_citations, validate_article_json, validate_article_texts,
};
pub use blob_store::{BlobError, BlobStore};
pub use budget::{
    BudgetCeiling, BudgetError, BudgetLedger, BudgetLimits, BudgetMeasure, BudgetPurpose,
    BudgetWindow, TokenPrices,
};
pub use capture_operation::{
    AnalysisFailure, CaptureEnd, CaptureOperation, CaptureOperations, RepeatFailure, ReportCause,
};
pub use channel_digest_recap::{
    DigestManifestAttemptError, DigestManifestAttemptOutcome, DigestManifestError,
    DigestManifestRequest, DigestSourceClient, DigestSourceClientError, DigestSourceClientSettings,
    DigestSourceSecret, VerifiedDigestManifest, attempt_digest_manifest, verify_digest_manifest,
};
pub use channel_digest_recap_context::{
    CHANNEL_RECAP_CONTEXT_VERSION, ChannelRecapContextError, ChannelRecapContextPolicy,
    ChannelRecapOmission, ChannelRecapOmissionReason, PreparedChannelRecapContext,
    PreparedChannelRecapSource, prepare_channel_recap_context,
};
pub use channel_digest_recap_evaluation::{
    ChannelRecapEvalCaseReport, ChannelRecapEvalCheck, ChannelRecapEvaluationError,
    ChannelRecapEvaluationReport, run_committed_channel_recap_evaluation,
};
pub use channel_digest_recap_pipeline::{ChannelRecapPipeline, ChannelRecapPipelineError};
pub use channel_digest_recap_prompt::{
    CHANNEL_RECAP_PROMPT_VERSION, ChannelRecapGenerationError, ChannelRecapProviderRequest,
    ChannelRecapSourceContent, ChannelRecapSourceLabel, build_channel_recap_provider_request,
};
pub use channel_digest_recap_result::{
    ChannelDigestRecap, ChannelRecapCitation, ChannelRecapContextVersion,
    ChannelRecapContractVersion, ChannelRecapCoverage, ChannelRecapModelOutput,
    ChannelRecapNotableItem, ChannelRecapOutputLanguage, ChannelRecapPromptVersion,
    ChannelRecapResultError, ChannelRecapTopic, ChannelRecapWarning, channel_digest_recap_schema,
    channel_recap_model_output_schema, compose_channel_digest_recap, validate_channel_digest_recap,
    validate_channel_recap_model_output,
};
pub use channel_digest_recap_store::{
    ChannelRecapAdmissionError, ChannelRecapInbox, ChannelRecapInboxAdmission,
    ChannelRecapInboxError, ChannelRecapResultProjection, ChannelRecapResultReadError,
    ChannelRecapRunError, ChannelRecapRunState, ChannelRecapRunStore, admit_channel_digest_recap,
};
pub use chunking::{CHUNKING_VERSION, Chunk, ChunkPolicy, ChunkPolicyError, chunk_article};
pub use config::{
    AdminConfig, BlobsConfig, CHANNEL_RECAP_ACK_WAIT_SECONDS, ChannelRecapConfig,
    ChannelRecapProviderMode, Config, ConfigError, Limits, MIN_SNAPSHOT_BLOB_BYTES, StorageConfig,
};
pub use config_api::ApiConfig;
pub use config_embeddings::EmbeddingsProviderConfig;
pub use config_ingest::{INGEST_ACK_WAIT_SECONDS, IngestConfig, IngestProviderMode};
pub use config_questions::QuestionsConfig;
pub use context::{
    ContextError, GenerationRequest, PreparedContext, build_generation_request, prepare_context,
};
pub use controlled::{ControlledProvider, SpendControls};
pub use database::{Database, PersistenceError};
pub use deferred::{
    DeferReason, DeferredDeliveries, DeferredDelivery, DeferredStats, NewDeferredDelivery,
};
pub use deletion::{
    DeletionCounts, DeletionError, DeletionReceipt, DeletionScope, delete_source, delete_tenant,
    execute_deletion, verify_scope_empty,
};
pub use deletion_ack::{DELETION_ACK_REARM_AFTER, DeletionAcknowledgement};
pub use deletion_blobs::collect_pending_blobs;
pub use deterministic_provider::ExtractiveArticleProvider;
pub use document_intake::{DocumentIntake, DocumentIntakeError, DocumentIntakeOutcome};
pub use embedding_http::{
    EmbeddingsBackend, EmbeddingsSettings, EmbeddingsWireError, HttpEmbeddings,
};
pub use embeddings::{
    ControlledEmbeddings, EmbeddingIdentity, EmbeddingProvider, EmbeddingResponse,
    ScriptedEmbeddingProvider, ScriptedEmbeddingSuccess,
};
pub use evaluation::{
    CaseScore, CheckOutcome, EvalCase, EvalExpectations, EvalSource, EvaluationError,
    EvaluationReport, ResponseSet, SetScore, load_case_bytes, load_cases, render_report,
    run_committed_evaluation, run_offline, score_case, score_response_sets,
};
pub use event_outbox::{
    EnqueueOutcome, EventCause, EventOutbox, EventOutboxError, OutboxFact, OutboxSubject,
    knowledge_outbox,
};
pub use family_analysis::{
    ArchiveAnalysis, ArchiveDecision, ArchiveProjectAnalysis, FamilyValidationError,
    RepositoryAnalysis, RepositoryReadmeEvidence, SocialAnalysis, SocialConfidence,
    archive_analysis_schema, archive_generation_request, archive_project_analysis_schema,
    archive_project_context, archive_project_generation_request, repository_analysis_schema,
    repository_context, repository_generation_request, social_analysis_schema, social_context,
    social_generation_request, validate_archive_analysis, validate_archive_project_analysis,
    validate_repository_analysis, validate_social_analysis,
};
pub use family_pipeline::{
    ArchiveAnalysisExecution, FamilyPipeline, FamilyPipelineError, RepositoryAnalysisExecution,
    RepositoryReadmeError, RepositoryReadmeResolver,
};
pub use github_readme::{GithubReadmeClient, GithubReadmeClientError, GithubReadmeClientSettings};
pub use indexer::{
    EMBEDDING_STORAGE_DIMENSIONS, EmbeddingWrite, Indexer, IndexerLimits, IndexingIdentity,
    IndexingOutcome, IndexingTarget, PendingSource, count_pending_indexing, pending_indexing_batch,
    record_indexing_failure, store_embeddings,
};
pub use library_removal::{
    LibraryRemovalError, LibrarySource, RemovalOutcome, bring_back, remove_from_library,
};
pub use model_usage::{
    DailyUsage, LimitUsage, LimitWindow, MODEL_USAGE_MAX_DAYS, ModelUsage, ModelUsageReport,
    SpendLimitName,
};
pub use note_analysis::{
    NOTE_CONTEXT_CHARACTERS, NOTES_OWNER, NoteAnalysis, NoteBlobError, NoteRevision, is_markdown,
    note_analysis_schema, note_context, note_context_version, note_generation_request,
    read_note_blob, read_note_text, validate_note_analysis,
};
pub use notes_inbox::{NoteAdmission, NoteChange, NotesInbox};
pub use openrouter::{
    AnswerFacts, OpenRouterProvider, OpenRouterSettings, OpenRouterWireError, ReasoningEffort,
    RetryPolicy, chat_completion_body, classify_error, parse_success_envelope,
};
pub use passages::{
    FoundPassages, LibraryFamily, PASSAGE_CHARACTERS, PASSAGE_LIMIT, PASSAGES_PER_SOURCE, Passage,
    PassageFinder, PassageQuery, PassageSearch,
};
pub use pipeline::{ArticlePipeline, PipelineError};
pub use provider::{
    LlmProvider, ProviderError, ProviderFailure, ProviderFailureClass, ProviderIdentity,
    ProviderResponse, ProviderUsage, ScriptedProvider,
};
pub use provider_secret::ProviderSecret;
pub use question_evaluation::{
    InjectionScore, render_question_injections, score_question_injections,
};
pub use questions::{
    AnswerStatement, AnswerView, CitedPassage, NewQuestion, OPEN_QUESTIONS, QUESTION_CHARACTERS,
    QUESTION_PAGE, QUESTION_PAGE_MAX, QUESTION_PROMPT_VERSION, QuestionAnswer, QuestionCursor,
    QuestionError, QuestionFailure, QuestionFailureView, QuestionPage, QuestionPassage,
    QuestionState, QuestionView, QuestionWorker, Questions, question_request,
    validate_question_answer,
};
pub use rate_limit::RateLimiter;
pub use reanalysis::{Reanalyses, ReanalysisError, ReanalysisWorker};
pub use reindex::{
    ReindexScope, ReindexSourceOutcome, ReindexSummary, count_sources_of_other_identities,
    execute_reindex, plan_reindex, rebuild_search_documents,
};
pub use repository_analysis::{
    RepositoryAnalysisAdmission, RepositoryAnalysisConsumer, RepositoryAnalysisError,
};
pub use result_reader_secret::ResultReaderSecret;
pub use runs::{
    AnalysisIdentity, AnalysisRun, Attempt, AttemptInput, AttemptOutcome, AttemptReason, RunState,
    SourceReference, SourceRevision,
};
pub use search::{
    HybridRetriever, RankingPath, ReadStateFilter, SearchDocumentProjection, SearchError,
    SearchPage, SearchQuery, SearchResult, SemanticLeg, hybrid_search_page, record_search_document,
    record_search_projection_input, search_page,
};
pub use source_analysis::{SourceAnalysis, SourceFamily, read_source_analysis};
pub use source_inbox::{
    ArchiveConversationSource, ArchiveProjectSource, SourceInbox, SourceInboxAdmission,
    SourceInboxError,
};
pub use telemetry::{TelemetryError, ValidationClass, init_telemetry, record_validation_failure};
pub use text_rules::TextFault;
pub use user_content::{
    AnalysisState, AnalysisTag, CollectionEntry, CollectionItem, CollectionPage, CollectionSummary,
    CollectionTarget, FeedbackCategory, HighlightAnchor, HighlightStyle, ReadState, TagName,
    TagSummary, UserContentError, UserContentList, UserContentPage, add_collection_item,
    create_collection, create_highlight, create_tag, delete_collection, delete_tag,
    list_collection_items, list_collections, list_tags, merge_tags, move_collection_item,
    record_feedback, remove_collection_item, rename_collection, rename_tag, set_analysis_state,
    set_favorite, set_read_state, tag_analysis, tag_name, untag_analysis,
    validate_highlight_anchor,
};
