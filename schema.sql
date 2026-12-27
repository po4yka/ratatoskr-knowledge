-- Each index stands behind a look at the catalogue. `create index if not exists` locks the table
-- against writers even when the index is there, and holds the lock until the whole file is applied.
-- The operator jobs apply this file next to the running service, so that could be a deadlock.

create schema if not exists knowledge;

create extension if not exists vector;

create table if not exists knowledge.source_refs (
    source_ref_id uuid primary key,
    tenant_ref text not null,
    owner_context text not null,
    ai_archive_id text not null default '',
    source_document_id text not null,
    content_digest_algorithm text not null,
    content_digest_hex text not null,
    source_blob jsonb not null,
    created_at timestamptz not null default now(),
    constraint source_refs_owner_context_check
        check (owner_context ~ '^[a-z][a-z0-9-]{1,63}$'),
    constraint source_refs_digest_algorithm_check
        check (content_digest_algorithm = 'sha256'),
    constraint source_refs_digest_hex_check
        check (content_digest_hex ~ '^[0-9a-f]{64}$'),
    constraint source_refs_identity_key unique (
        tenant_ref,
        owner_context,
        ai_archive_id,
        source_document_id,
        content_digest_algorithm,
        content_digest_hex
    )
);

-- XR-021 CONTRACTS.md R5-02 rule 4: an extracted document has one identity per tenant and content
-- digest, whatever document id an event carries. Knowledge's own snapshots keep the identity key.
do $$ begin if to_regclass('knowledge.source_refs_document_digest_key') is null then
    create unique index source_refs_document_digest_key
        on knowledge.source_refs (tenant_ref, content_digest_hex)
        where owner_context = 'ratatoskr-extractor';
end if; end $$;

do $$ begin if to_regclass('knowledge.source_refs_ai_archive_idx') is null then
    create index source_refs_ai_archive_idx
        on knowledge.source_refs (tenant_ref, ai_archive_id)
        where ai_archive_id <> '';
end if; end $$;

create table if not exists knowledge.analysis_runs (
    run_id uuid primary key,
    source_ref_id uuid not null references knowledge.source_refs(source_ref_id),
    contract_version text not null,
    prompt_version text not null,
    context_builder_version text not null,
    model_policy text not null,
    -- 0 for the first analysis of a revision with these versions, and one more for each repeat.
    repeat_number integer not null default 0,
    state text not null default 'queued',
    -- Why the document was refused before any provider call.
    failure_code text,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    constraint analysis_runs_repeat_number_check check (repeat_number >= 0),
    constraint analysis_runs_failure_check check (failure_code is null or state = 'failed'),
    constraint analysis_runs_state_check check (state in (
        'queued',
        'context_prepared',
        'model_requested',
        'response_received',
        'schema_validated',
        'repaired',
        'persisted',
        'indexed',
        'completed',
        'failed'
    )),
    constraint analysis_runs_identity_key unique (
        source_ref_id,
        contract_version,
        prompt_version,
        context_builder_version,
        model_policy,
        repeat_number
    )
);

create table if not exists knowledge.analysis_attempts (
    run_id uuid not null references knowledge.analysis_runs(run_id),
    ordinal smallint not null,
    reason text not null,
    provider text not null,
    model_policy text not null,
    model text,
    provider_request_id text,
    raw_response jsonb,
    input_tokens bigint,
    output_tokens bigint,
    outcome text not null,
    validation_code text,
    duration_ms integer,
    http_status smallint,
    error_class text,
    created_at timestamptz not null default now(),
    primary key (run_id, ordinal),
    constraint analysis_attempts_ordinal_check check (ordinal >= 1),
    constraint analysis_attempts_reason_check check (reason in ('initial', 'retry', 'repair')),
    constraint analysis_attempts_outcome_check check (outcome in (
        'requested',
        'transient_failure',
        'permanent_failure',
        'response_received',
        'invalid',
        'accepted',
        'interrupted'
    )),
    constraint analysis_attempts_usage_check check (
        (input_tokens is null or input_tokens >= 0)
        and (output_tokens is null or output_tokens >= 0)
    ),
    constraint analysis_attempts_model_check
        check (model is null or char_length(model) between 1 and 128),
    constraint analysis_attempts_duration_check
        check (duration_ms is null or duration_ms >= 0),
    constraint analysis_attempts_status_check
        check (http_status is null or http_status between 100 and 599),
    constraint analysis_attempts_error_class_check check (error_class is null or error_class in (
        'timeout',
        'network',
        'rate_limited',
        'server_error',
        'auth_error',
        'payment_required',
        'model_unavailable',
        'request_invalid',
        'size_limit',
        'budget_exhausted',
        'output_truncated',
        'provider_truncated',
        'unclassified'
    ))
);

create table if not exists knowledge.deletion_records (
    deletion_id uuid primary key,
    tenant_ref text not null,
    scope text not null,
    owner_context text,
    ai_archive_id text,
    source_document_id text,
    source_refs_deleted integer not null,
    analysis_runs_deleted integer not null,
    analysis_attempts_deleted integer not null,
    analysis_outputs_deleted integer not null,
    search_projection_inputs_deleted integer not null,
    search_documents_deleted integer not null,
    embedding_chunks_deleted integer not null,
    embedding_failures_deleted integer not null,
    tags_deleted integer not null default 0,
    taggings_deleted integer not null default 0,
    collections_deleted integer not null default 0,
    collection_items_deleted integer not null default 0,
    analysis_user_states_deleted integer not null default 0,
    highlights_deleted integer not null default 0,
    analysis_feedback_deleted integer not null default 0,
    source_analysis_inbox_deleted integer not null default 0,
    source_analysis_heads_deleted integer not null default 0,
    ai_archive_object_inbox_deleted integer not null default 0,
    repository_analysis_requests_deleted integer not null default 0,
    ai_archive_tombstones_deleted integer not null default 0,
    social_tombstones_deleted integer not null default 0,
    outbox_deleted integer not null default 0,
    channel_recap_rows_deleted integer not null default 0,
    notes_files_deleted integer not null default 0,
    notes_disconnections_deleted integer not null default 0,
    capture_operations_deleted integer not null default 0,
    budget_notices_deleted integer not null default 0,
    deferred_deliveries_deleted integer not null default 0,
    waiting_sources_deleted integer not null default 0,
    questions_deleted integer not null default 0,
    removed_sources_deleted integer not null default 0,
    reanalysis_requests_deleted integer not null default 0,
    blob_digests_removed integer not null,
    completed_at timestamptz not null default now(),
    constraint deletion_records_scope_check check (scope in ('tenant', 'source', 'archive'))
);

do $$ begin if to_regclass('knowledge.deletion_records_tenant_idx') is null then
    create index deletion_records_tenant_idx
        on knowledge.deletion_records (tenant_ref, completed_at desc);
end if; end $$;

create table if not exists knowledge.provider_usage (
    usage_id uuid primary key,
    purpose text not null,
    provider text not null,
    model text not null,
    input_tokens bigint not null,
    output_tokens bigint not null,
    estimated_cost_micro_usd bigint not null,
    recorded_at timestamptz not null default now(),
    constraint provider_usage_purpose_check check (
        purpose in ('inference', 'question', 'archive', 'embeddings')
    ),
    constraint provider_usage_tokens_check check (
        input_tokens >= 0 and output_tokens >= 0
    ),
    constraint provider_usage_cost_check check (estimated_cost_micro_usd >= 0),
    constraint provider_usage_model_check check (char_length(model) between 1 and 128),
    constraint provider_usage_provider_check check (provider ~ '^[a-z][a-z0-9_-]{0,63}$')
);

do $$ begin if to_regclass('knowledge.provider_usage_window_idx') is null then
    create index provider_usage_window_idx
        on knowledge.provider_usage (purpose, provider, recorded_at);
end if; end $$;

do $$ begin if to_regclass('knowledge.provider_usage_recorded_idx') is null then
    create index provider_usage_recorded_idx on knowledge.provider_usage (recorded_at);
end if; end $$;

create table if not exists knowledge.analysis_outputs (
    output_id uuid primary key,
    run_id uuid not null references knowledge.analysis_runs(run_id),
    result jsonb not null,
    raw_response jsonb not null,
    document jsonb not null,
    accepted boolean not null default true,
    created_at timestamptz not null default now(),
    constraint analysis_outputs_result_object_check check (jsonb_typeof(result) = 'object'),
    constraint analysis_outputs_document_object_check check (jsonb_typeof(document) = 'object')
);

create table if not exists knowledge.repository_analysis_requests (
    request_id uuid primary key,
    tenant_ref text not null,
    repository_id uuid not null,
    github_repository_numeric_id bigint not null,
    source_revision jsonb not null,
    repository_attributes jsonb not null,
    -- The digest of the source revision that the request makes.
    content_digest_hex text not null,
    -- The time in the request id, which the Catalog creates with the revision, or else the first
    -- admission. It orders the revisions of one repository.
    requested_at timestamptz not null,
    requested_contract text not null,
    idempotency_digest_hex text not null unique,
    cause_event_id uuid not null,
    cause_correlation_id text not null,
    state text not null default 'pending',
    analysis_result_ref text,
    failure_code text,
    retryable boolean,
    terminal_at timestamptz,
    created_at timestamptz not null default now(),
    constraint repository_analysis_numeric_id_check check (github_repository_numeric_id > 0),
    constraint repository_analysis_idempotency_digest_check
        check (idempotency_digest_hex ~ '^[0-9a-f]{64}$'),
    constraint repository_analysis_content_digest_check
        check (content_digest_hex ~ '^[0-9a-f]{64}$'),
    constraint repository_analysis_state_check
        check (state in ('pending', 'completed', 'failed')),
    constraint repository_analysis_terminal_check check (
        (state = 'pending' and analysis_result_ref is null and failure_code is null and retryable is null and terminal_at is null)
        or (state = 'completed' and analysis_result_ref is not null and failure_code is null and retryable is null and terminal_at is not null)
        or (state = 'failed' and analysis_result_ref is null and failure_code is not null and retryable is not null and terminal_at is not null)
    )
);

-- At-least-once source deliveries are claimed before family-specific analysis starts. Snapshot
-- payloads are state-carried contract values, never a producer-table dependency.
create table if not exists knowledge.source_analysis_inbox (
    event_id uuid primary key,
    subject text not null,
    family text not null,
    tenant_ref text not null,
    archive_id text,
    source_id text not null,
    content_digest_hex text not null,
    observed_at timestamptz not null,
    snapshot jsonb not null,
    accepted_at timestamptz not null default now(),
    constraint source_analysis_inbox_subject_check check (subject in (
        'social.source.captured.v1', 'social.source.updated.v1',
        'ai_archive.conversation.added.v1', 'ai_archive.conversation.updated.v1',
        'ai_archive.project.added.v1', 'ai_archive.project.updated.v1',
        'ai_archive.subject.tombstoned.v1'
    )),
    constraint source_analysis_inbox_family_check check (family in ('social', 'ai_archive')),
    constraint source_analysis_inbox_digest_check check (content_digest_hex ~ '^[0-9a-f]{64}$'),
    constraint source_analysis_inbox_snapshot_object_check check (jsonb_typeof(snapshot) = 'object')
);

do $$ begin if to_regclass('knowledge.source_analysis_inbox_archive_idx') is null then
    create index source_analysis_inbox_archive_idx
        on knowledge.source_analysis_inbox (tenant_ref, archive_id, source_id)
        where archive_id is not null;
end if; end $$;

-- Channel recap commands are retained as content-free typed receipts. The natural request identity
-- converges redeliveries carrying a different transport command id.
create table if not exists knowledge.channel_recap_inbox (
    command_id uuid primary key,
    owner_ref text not null,
    operation_id uuid not null,
    digest_run_id uuid not null,
    manifest_ref text not null,
    manifest_digest_hex text not null,
    window_start_at timestamptz not null,
    window_end_at timestamptz not null,
    source_count integer not null,
    channel_count integer not null,
    analysis_family text not null,
    analysis_contract text not null,
    output_language text not null,
    request_payload jsonb not null,
    accepted_at timestamptz not null default now(),
    constraint channel_recap_inbox_owner_check
        check (owner_ref ~ '^user:[0-9a-f-]{36}$'),
    constraint channel_recap_inbox_manifest_ref_check
        check (manifest_ref ~ '^channel-digest-manifest:[0-9a-f-]{36}$'),
    constraint channel_recap_inbox_manifest_digest_check
        check (manifest_digest_hex ~ '^[0-9a-f]{64}$'),
    constraint channel_recap_inbox_window_check
        check (window_start_at < window_end_at and window_end_at <= window_start_at + interval '7 days'),
    constraint channel_recap_inbox_count_check
        check (source_count between 1 and 100 and channel_count between 1 and 20
            and channel_count <= source_count),
    constraint channel_recap_inbox_family_check
        check (analysis_family = 'channel_digest_recap'),
    constraint channel_recap_inbox_contract_check
        check (analysis_contract = 'channel_digest_recap.v1'),
    constraint channel_recap_inbox_language_check
        check (output_language in ('ru', 'en')),
    constraint channel_recap_inbox_payload_object_check
        check (jsonb_typeof(request_payload) = 'object'),
    constraint channel_recap_inbox_semantic_key unique (
        owner_ref,
        digest_run_id,
        manifest_digest_hex,
        analysis_contract,
        output_language
    )
);

create table if not exists knowledge.channel_recap_runs (
    recap_run_id uuid primary key,
    inbox_command_id uuid not null unique
        references knowledge.channel_recap_inbox(command_id),
    owner_ref text not null,
    digest_run_id uuid not null,
    manifest_digest_hex text not null,
    analysis_family text not null,
    analysis_contract text not null,
    prompt_version text not null,
    context_version text not null,
    output_language text not null,
    state text not null default 'received',
    manifest_attempt_count smallint not null default 0,
    manifest_retry_not_before timestamptz,
    attempt_count smallint not null default 0,
    failure_code text,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    constraint channel_recap_runs_state_check check (state in (
        'received', 'manifest_retry', 'manifest_verified', 'context_prepared',
        'model_requested', 'response_received', 'schema_validated', 'repaired',
        'persisted', 'completed', 'failed'
    )),
    constraint channel_recap_runs_attempt_check check (attempt_count between 0 and 2),
    constraint channel_recap_runs_manifest_attempt_check check (
        manifest_attempt_count between 0 and 2
        and ((state = 'manifest_retry') = (manifest_retry_not_before is not null))
    ),
    constraint channel_recap_runs_terminal_check check (
        (state = 'failed' and failure_code is not null)
        or (state <> 'failed' and failure_code is null)
    ),
    constraint channel_recap_runs_identity_key unique (
        owner_ref,
        digest_run_id,
        manifest_digest_hex,
        analysis_contract,
        prompt_version,
        context_version,
        output_language
    )
);

-- Exact accepted source evidence is committed before provider work. The JSON value is bounded by
-- the source client and verifier; the scalar columns preserve the natural immutable identity.
create table if not exists knowledge.channel_recap_manifests (
    recap_run_id uuid primary key references knowledge.channel_recap_runs(recap_run_id),
    owner_ref text not null,
    digest_run_id uuid not null,
    manifest_ref text not null,
    manifest_digest_hex text not null,
    window_start_at timestamptz not null,
    window_end_at timestamptz not null,
    source_count integer not null,
    channel_count integer not null,
    manifest jsonb not null,
    accepted_at timestamptz not null default now(),
    constraint channel_recap_manifests_digest_check
        check (manifest_digest_hex ~ '^[0-9a-f]{64}$'),
    constraint channel_recap_manifests_window_check check (window_start_at < window_end_at),
    constraint channel_recap_manifests_count_check check (
        source_count between 1 and 100 and channel_count between 1 and 20
        and channel_count <= source_count
    ),
    constraint channel_recap_manifests_object_check check (jsonb_typeof(manifest) = 'object'),
    constraint channel_recap_manifests_identity_key unique (
        owner_ref, digest_run_id, manifest_ref, manifest_digest_hex
    )
);

create table if not exists knowledge.channel_recap_attempts (
    recap_run_id uuid not null references knowledge.channel_recap_runs(recap_run_id),
    ordinal smallint not null,
    reason text not null,
    provider text not null,
    model text not null,
    provider_request_id text,
    raw_response jsonb,
    raw_response_digest_hex text,
    input_tokens bigint,
    output_tokens bigint,
    outcome text not null,
    validation_code text,
    failure_class text,
    duration_ms integer not null,
    created_at timestamptz not null default now(),
    primary key (recap_run_id, ordinal),
    constraint channel_recap_attempts_ordinal_check check (ordinal between 1 and 2),
    constraint channel_recap_attempts_reason_check check (reason in ('initial', 'retry', 'repair')),
    constraint channel_recap_attempts_outcome_check check (outcome in (
        'requested', 'response_received', 'accepted', 'invalid',
        'transient_failure', 'permanent_failure', 'interrupted'
    )),
    constraint channel_recap_attempts_digest_check check (
        raw_response_digest_hex is null or raw_response_digest_hex ~ '^[0-9a-f]{64}$'
    ),
    constraint channel_recap_attempts_raw_link_check check (
        (raw_response is null) = (raw_response_digest_hex is null)
    ),
    constraint channel_recap_attempts_usage_check check (
        (input_tokens is null or input_tokens >= 0) and (output_tokens is null or output_tokens >= 0)
    ),
    constraint channel_recap_attempts_duration_check check (duration_ms >= 0),
    constraint channel_recap_attempts_validation_check check (
        validation_code is null or validation_code in (
            'json_syntax', 'schema', 'grounding', 'wordless', 'language', 'unfinished'
        )
    ),
    constraint channel_recap_attempts_failure_check check (
        failure_class is null or failure_class in (
            'timeout', 'network', 'rate_limited', 'server_error', 'auth_error',
            'payment_required', 'model_unavailable', 'request_invalid', 'size_limit',
            'budget_exhausted', 'output_truncated', 'provider_truncated', 'unclassified'
        )
    )
);

create table if not exists knowledge.channel_recap_results (
    result_id uuid primary key,
    recap_run_id uuid not null unique references knowledge.channel_recap_runs(recap_run_id),
    result jsonb not null,
    result_digest_hex text not null,
    coverage jsonb not null,
    created_at timestamptz not null default now(),
    constraint channel_recap_results_result_object_check check (jsonb_typeof(result) = 'object'),
    constraint channel_recap_results_coverage_object_check check (jsonb_typeof(coverage) = 'object'),
    constraint channel_recap_results_digest_check check (result_digest_hex ~ '^[0-9a-f]{64}$')
);

-- Authoritative archive deletion facts are retained after their derived source snapshots are
-- removed so an old at-least-once conversation delivery cannot recreate a tombstoned projection.
create table if not exists knowledge.ai_archive_tombstones (
    event_id uuid primary key,
    tenant_ref text not null,
    archive_id text not null,
    subject_kind text not null,
    subject_id text,
    observed_at timestamptz not null,
    constraint ai_archive_tombstones_subject_kind_check
        check (subject_kind in ('archive', 'conversation', 'project', 'artifact')),
    constraint ai_archive_tombstones_subject_id_check
        check ((subject_kind = 'archive' and subject_id is null)
            or (subject_kind <> 'archive' and subject_id is not null))
);

do $$ begin if to_regclass('knowledge.ai_archive_tombstones_lookup_idx') is null then
    create index ai_archive_tombstones_lookup_idx
        on knowledge.ai_archive_tombstones (tenant_ref, subject_kind, subject_id, observed_at desc);
end if; end $$;

-- Project and Artifact state is retained as a contract receipt. These objects do not enter the
-- conversation analysis family until Knowledge owns an authorized byte resolver and a typed
-- analysis contract for them.
create table if not exists knowledge.ai_archive_object_inbox (
    event_id uuid primary key,
    subject text not null,
    tenant_ref text not null,
    archive_id text not null,
    object_kind text not null,
    object_id text not null,
    observed_at timestamptz not null,
    payload jsonb not null,
    accepted_at timestamptz not null default now(),
    constraint ai_archive_object_inbox_subject_check check (subject in (
        'ai_archive.archive.imported.v1',
        'ai_archive.project.added.v1', 'ai_archive.project.updated.v1',
        'ai_archive.artifact.added.v1', 'ai_archive.artifact.updated.v1'
    )),
    constraint ai_archive_object_inbox_kind_check check (object_kind in ('archive', 'project', 'artifact')),
    constraint ai_archive_object_inbox_payload_object_check check (jsonb_typeof(payload) = 'object')
);

create table if not exists knowledge.source_analysis_heads (
    family text not null,
    tenant_ref text not null,
    source_id text not null,
    content_digest_hex text not null,
    observed_at timestamptz not null,
    inbox_event_id uuid not null references knowledge.source_analysis_inbox (event_id),
    primary key (family, tenant_ref, source_id),
    constraint source_analysis_heads_family_check check (family in ('social', 'ai_archive')),
    constraint source_analysis_heads_digest_check check (content_digest_hex ~ '^[0-9a-f]{64}$')
);

-- Changeset OBS-023: the ordering guard of note file changes. One row per file holds the highest
-- connection sequence that Knowledge applied and whether that change was a deletion, so a lower
-- sequence is never applied and a deletion keeps its row. It holds no path and no text.
create table if not exists knowledge.notes_files (
    tenant_ref text not null,
    file_id uuid not null,
    connection_id uuid not null,
    connection_sequence bigint not null,
    deleted boolean not null,
    updated_at timestamptz not null default now(),
    primary key (tenant_ref, file_id),
    constraint notes_files_sequence_check check (connection_sequence >= 1)
);

do $$ begin if to_regclass('knowledge.notes_files_connection_idx') is null then
    create index notes_files_connection_idx
        on knowledge.notes_files (tenant_ref, connection_id);
end if; end $$;

-- One row per removed vault connection: a late file change of a removed connection creates
-- nothing. Connection ids are never reused, so the row is final.
create table if not exists knowledge.notes_disconnections (
    tenant_ref text not null,
    connection_id uuid not null,
    disconnected_at timestamptz not null default now(),
    primary key (tenant_ref, connection_id)
);

do $$ begin if to_regclass('knowledge.repository_analysis_pending_idx') is null then
    create index repository_analysis_pending_idx
        on knowledge.repository_analysis_requests (tenant_ref, created_at)
        where state = 'pending';
end if; end $$;

do $$ begin if to_regclass('knowledge.one_accepted_output_per_run') is null then
    create unique index one_accepted_output_per_run
        on knowledge.analysis_outputs(run_id)
        where accepted;
end if; end $$;

-- Knowledge-owned user content. All rows carry the tenant explicitly: callers must still prove
-- that the referenced analysis/source belongs to it before inserting or reading the row.
create table if not exists knowledge.tags (
    tag_id uuid primary key,
    tenant_ref text not null,
    normalized_name text not null,
    display_name text not null,
    created_at timestamptz not null default now(),
    constraint tags_normalized_name_check check (char_length(normalized_name) between 1 and 128),
    constraint tags_display_name_check check (char_length(display_name) between 1 and 128),
    constraint tags_tenant_normalized_name_key unique (tenant_ref, normalized_name)
);

create table if not exists knowledge.analysis_taggings (
    tag_id uuid not null references knowledge.tags(tag_id) on delete cascade,
    output_id uuid not null references knowledge.analysis_outputs(output_id) on delete cascade,
    tenant_ref text not null,
    created_at timestamptz not null default now(),
    primary key (tag_id, output_id)
);

-- What the user keeps on a source whose analysis a deletion removed, until search shows the next one.
-- Only ids, never a text. It holds nothing for a source that has an analysis which search shows.
create table if not exists knowledge.waiting_sources (
    tenant_ref text not null,
    source_id text not null,
    favorite boolean not null,
    waiting_since timestamptz not null default now(),
    primary key (tenant_ref, source_id)
);

create table if not exists knowledge.waiting_taggings (
    tag_id uuid not null references knowledge.tags(tag_id) on delete cascade,
    tenant_ref text not null,
    source_id text not null,
    created_at timestamptz not null,
    primary key (tag_id, source_id),
    foreign key (tenant_ref, source_id) references knowledge.waiting_sources on delete cascade
);

do $$ begin if to_regclass('knowledge.waiting_taggings_source_idx') is null then
    create index waiting_taggings_source_idx
        on knowledge.waiting_taggings (tenant_ref, source_id);
end if; end $$;

do $$ begin if to_regclass('knowledge.analysis_taggings_tenant_output_idx') is null then
    create index analysis_taggings_tenant_output_idx
        on knowledge.analysis_taggings (tenant_ref, output_id);
end if; end $$;

create table if not exists knowledge.collections (
    collection_id uuid primary key,
    tenant_ref text not null,
    normalized_name text not null,
    name text not null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    constraint collections_normalized_name_check
        check (char_length(normalized_name) between 1 and 256),
    constraint collections_name_check check (char_length(name) between 1 and 256),
    constraint collections_tenant_normalized_name_key unique (tenant_ref, normalized_name)
);

do $$ begin if to_regclass('knowledge.collections_tenant_updated_idx') is null then
    create index collections_tenant_updated_idx
        on knowledge.collections (tenant_ref, updated_at desc);
end if; end $$;

create table if not exists knowledge.collection_items (
    collection_id uuid not null references knowledge.collections(collection_id) on delete cascade,
    position integer not null,
    tenant_ref text not null,
    output_id uuid references knowledge.analysis_outputs(output_id) on delete cascade,
    source_ref_id uuid references knowledge.source_refs(source_ref_id) on delete cascade,
    -- The place of a source that waits for its next analysis. No list or count shows it.
    waiting_source_id text,
    created_at timestamptz not null default now(),
    foreign key (tenant_ref, waiting_source_id)
        references knowledge.waiting_sources on delete cascade,
    constraint collection_items_collection_position_key unique (collection_id, position)
        deferrable initially immediate,
    constraint collection_items_position_check check (position >= 0),
    constraint collection_items_exactly_one_target_check check (
        num_nonnulls(output_id, source_ref_id, waiting_source_id) = 1
    ),
    constraint collection_items_unique_output unique (collection_id, output_id),
    constraint collection_items_unique_source unique (collection_id, source_ref_id),
    constraint collection_items_unique_waiting unique (collection_id, waiting_source_id)
);

do $$ begin if to_regclass('knowledge.collection_items_waiting_idx') is null then
    create index collection_items_waiting_idx
        on knowledge.collection_items (tenant_ref, waiting_source_id)
        where waiting_source_id is not null;
end if; end $$;

create table if not exists knowledge.analysis_user_states (
    tenant_ref text not null,
    output_id uuid not null references knowledge.analysis_outputs(output_id) on delete cascade,
    read_state text not null default 'unread',
    favorite boolean not null default false,
    updated_at timestamptz not null default now(),
    primary key (tenant_ref, output_id),
    constraint analysis_user_states_read_state_check check (read_state in ('unread', 'read'))
);

create table if not exists knowledge.highlights (
    highlight_id uuid primary key,
    tenant_ref text not null,
    output_id uuid not null references knowledge.analysis_outputs(output_id) on delete cascade,
    source_ref_id uuid not null references knowledge.source_refs(source_ref_id) on delete cascade,
    block_id uuid not null,
    start_offset integer not null,
    end_offset integer not null,
    style text not null,
    created_at timestamptz not null default now(),
    constraint highlights_offsets_check check (start_offset >= 0 and end_offset > start_offset),
    constraint highlights_style_check check (style in ('yellow', 'green', 'blue', 'pink', 'purple', 'underline')),
    constraint highlights_anchor_key unique (tenant_ref, output_id, block_id, start_offset, end_offset, style)
);

do $$ begin if to_regclass('knowledge.highlights_tenant_output_idx') is null then
    create index highlights_tenant_output_idx
        on knowledge.highlights (tenant_ref, output_id, created_at);
end if; end $$;

create table if not exists knowledge.analysis_feedback (
    feedback_id uuid primary key,
    tenant_ref text not null,
    output_id uuid not null references knowledge.analysis_outputs(output_id) on delete cascade,
    issue_category text not null,
    detail text,
    created_at timestamptz not null default now(),
    constraint analysis_feedback_category_check check (issue_category in (
        'incorrect', 'missing_context', 'unsupported_claim', 'poor_quality', 'other'
    )),
    constraint analysis_feedback_detail_check check (detail is null or char_length(detail) between 1 and 2_000)
);

do $$ begin if to_regclass('knowledge.analysis_feedback_tenant_output_idx') is null then
    create index analysis_feedback_tenant_output_idx
        on knowledge.analysis_feedback (tenant_ref, output_id, created_at desc);
end if; end $$;

create table if not exists knowledge.search_projection_inputs (
    source_ref_id uuid primary key references knowledge.source_refs(source_ref_id),
    latest_output_id uuid not null references knowledge.analysis_outputs(output_id),
    tenant_ref text not null,
    owner_context text not null,
    document_id uuid not null,
    title text not null,
    lead text not null,
    body text not null,
    updated_at timestamptz not null,
    constraint search_projection_inputs_output_identity unique (latest_output_id)
);

do $$ begin if to_regclass('knowledge.search_projection_inputs_tenant_idx') is null then
    create index search_projection_inputs_tenant_idx
        on knowledge.search_projection_inputs (tenant_ref, source_ref_id);
end if; end $$;

-- The text search configuration 'russian' stems a word of ASCII letters as English and every other word
-- as Russian, so one vector and one query serve both languages. crates/knowledge/src/search.rs uses the
-- same configuration for the match, the rank and the snippet.
create table if not exists knowledge.search_documents (
    search_document_id uuid primary key,
    source_ref_id uuid not null references knowledge.source_refs(source_ref_id),
    latest_output_id uuid not null,
    tenant_ref text not null,
    owner_context text not null,
    document_id uuid not null,
    title text not null,
    lead text not null,
    body text not null,
    search_vector tsvector generated always as (
        setweight(to_tsvector('russian', title), 'A')
        || setweight(to_tsvector('russian', lead), 'B')
        || setweight(to_tsvector('russian', body), 'C')
    ) stored,
    updated_at timestamptz not null,
    constraint search_documents_source_identity unique (source_ref_id)
);

do $$ begin if to_regclass('knowledge.search_documents_search_vector_idx') is null then
    create index search_documents_search_vector_idx
        on knowledge.search_documents using gin (search_vector);
end if; end $$;

do $$ begin if to_regclass('knowledge.search_documents_tenant_recency_idx') is null then
    create index search_documents_tenant_recency_idx
        on knowledge.search_documents (tenant_ref, updated_at desc);
end if; end $$;

do $$ begin if to_regclass('knowledge.search_documents_source_idx') is null then
    create index search_documents_source_idx
        on knowledge.search_documents (tenant_ref, document_id);
end if; end $$;

create table if not exists knowledge.embedding_chunks (
    embedding_chunk_id uuid primary key,
    source_ref_id uuid not null references knowledge.source_refs(source_ref_id),
    output_id uuid not null references knowledge.analysis_outputs(output_id),
    tenant_ref text not null,
    owner_context text not null,
    document_id uuid not null,
    ordinal integer not null,
    chunk_text text not null,
    chunk_digest_hex text not null,
    chunking_version text not null,
    provider text not null,
    model text not null,
    dimensions integer not null,
    prompt_version text not null,
    embedding vector(1536) not null,
    created_at timestamptz not null default now(),
    constraint embedding_chunks_ordinal_check check (ordinal >= 0),
    constraint embedding_chunks_digest_check
        check (chunk_digest_hex ~ '^[0-9a-f]{64}$'),
    constraint embedding_chunks_chunking_version_check
        check (char_length(chunking_version) between 1 and 64),
    constraint embedding_chunks_prompt_version_check
        check (char_length(prompt_version) between 1 and 64),
    constraint embedding_chunks_provider_check
        check (provider ~ '^[a-z][a-z0-9_-]{0,63}$'),
    constraint embedding_chunks_model_check
        check (char_length(model) between 1 and 128),
    constraint embedding_chunks_dimensions_check check (dimensions = 1536),
    constraint embedding_chunks_identity_key unique (
        source_ref_id,
        chunking_version,
        provider,
        model,
        prompt_version,
        ordinal
    )
);

do $$ begin if to_regclass('knowledge.embedding_chunks_embedding_hnsw_idx') is null then
    create index embedding_chunks_embedding_hnsw_idx
        on knowledge.embedding_chunks using hnsw (embedding vector_cosine_ops);
end if; end $$;

do $$ begin if to_regclass('knowledge.embedding_chunks_identity_idx') is null then
    create index embedding_chunks_identity_idx
        on knowledge.embedding_chunks (provider, model, prompt_version, chunking_version);
end if; end $$;

create table if not exists knowledge.embedding_failures (
    failure_id uuid primary key,
    source_ref_id uuid not null references knowledge.source_refs(source_ref_id),
    output_id uuid not null,
    tenant_ref text not null,
    chunking_version text not null,
    provider text not null,
    model text not null,
    prompt_version text not null,
    error_class text not null,
    attempt integer not null,
    detail_code text,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    constraint embedding_failures_chunking_version_check
        check (char_length(chunking_version) between 1 and 64),
    constraint embedding_failures_prompt_version_check
        check (char_length(prompt_version) between 1 and 64),
    constraint embedding_failures_provider_check
        check (provider ~ '^[a-z][a-z0-9_-]{0,63}$'),
    constraint embedding_failures_model_check
        check (char_length(model) between 1 and 128),
    constraint embedding_failures_class_check check (error_class in (
        'timeout',
        'network',
        'rate_limited',
        'server_error',
        'auth_error',
        'payment_required',
        'model_unavailable',
        'request_invalid',
        'size_limit',
        'budget_exhausted',
        'unclassified'
    )),
    constraint embedding_failures_attempt_check check (attempt >= 1),
    constraint embedding_failures_detail_code_check
        check (detail_code is null or char_length(detail_code) <= 128),
    constraint embedding_failures_identity_key unique (
        source_ref_id,
        chunking_version,
        provider,
        model,
        prompt_version
    )
);

-- The outbox of ratatoskr-service-runtime (crates/service-runtime/sql/messaging.sql in
-- ratatoskr-contracts), with one check of our own: the closed list of subjects. The payload is the
-- whole envelope. The message id is derived from the natural identity of the fact, so the row
-- drops the fact of a redelivery. The relay deletes a published row after the 7 days for which the
-- streams keep a message. No table may refer to a row.
create table if not exists knowledge.outbox (
    message_id       uuid        primary key,
    position         bigint      generated always as identity,
    subject          text        not null,
    payload          jsonb       not null,
    enqueued_at      timestamptz not null default clock_timestamp(),
    attempt_count    integer     not null default 0,
    next_attempt_at  timestamptz not null default clock_timestamp(),
    claimed_by       uuid,
    claimed_until    timestamptz,
    published_at     timestamptz,
    stream_sequence  bigint,
    last_error       text,
    undeliverable_at timestamptz,

    constraint outbox_subject_is_a_message_subject
        check (subject ~ '^(cmd|evt)(\.[a-z][a-z0-9_-]*){2,}\.v[1-9][0-9]*$'),
    constraint outbox_payload_is_an_object
        check (jsonb_typeof(payload) = 'object'),
    constraint outbox_attempt_count_is_not_negative
        check (attempt_count >= 0),
    constraint outbox_claim_is_whole
        check ((claimed_by is null) = (claimed_until is null)),
    constraint outbox_last_error_is_a_class
        check (last_error ~ '^[a-z][a-z0-9_]{0,63}$'),
    constraint outbox_has_one_final_state
        check (published_at is null or undeliverable_at is null),
    constraint outbox_subject_is_ours check (subject in (
        'evt.knowledge.analysis.completed.v1',
        'evt.knowledge.ai_archive_analysis.completed.v1',
        'evt.knowledge.repository_analysis.completed.v1',
        'evt.knowledge.repository_analysis.failed.v1',
        'evt.knowledge.deletion.acknowledged.v1',
        'evt.knowledge.channel_digest_recap.completed.v1',
        'evt.knowledge.channel_digest_recap.failed.v1',
        'evt.platform.operation.reported.v1',
        'evt.platform.notification.raised.v1'
    ))
);

-- One row for each operation that a capture handed over or that a user cancelled. The run is absent
-- until the document arrives, and again after the source of the run was deleted. A report ends the
-- operation, and its row stays so that a redelivery reports nothing twice.
create table if not exists knowledge.capture_operations (
    tenant_ref          text        not null,
    operation_id        uuid        not null,
    run_id              uuid        references knowledge.analysis_runs(run_id) on delete set null,
    cancel_requested_at timestamptz,
    reported_status     text,
    ready_raised_at     timestamptz,
    created_at          timestamptz not null default now(),
    primary key (tenant_ref, operation_id),
    constraint capture_operations_reported_status_check
        check (reported_status in ('succeeded', 'partially_succeeded', 'failed', 'cancelled'))
);

do $$ begin if to_regclass('knowledge.capture_operations_run_idx') is null then
    create index capture_operations_run_idx
        on knowledge.capture_operations (run_id) where run_id is not null;
end if; end $$;

-- The window of each spend ceiling for which a tenant was told last. A month is longer than the time
-- for which a published outbox row stays, so the row alone cannot stop a second notification.
create table if not exists knowledge.budget_notices (
    tenant_ref    text        not null,
    purpose       text        not null,
    measure       text        not null,
    budget_window text        not null,
    window_start  timestamptz not null,
    primary key (tenant_ref, purpose, measure, budget_window),
    constraint budget_notices_purpose_check check (
        purpose in ('inference', 'archive', 'embeddings')
    ),
    constraint budget_notices_measure_check check (measure in ('token', 'cost')),
    constraint budget_notices_window_check check (budget_window in ('daily', 'monthly'))
);

-- An ingest delivery that waits for a spend budget or an operator. Its message is acknowledged, so
-- this row is the only thing that brings the analysis back. The envelope can hold the full text of
-- the source. `failing` is the time that the delivery failed for another reason.
create table if not exists knowledge.deferred_deliveries (
    event_id        uuid        primary key,
    family          text        not null,
    tenant_ref      text        not null,
    source_id       text        not null,
    archive_id      text,
    -- The operation of the user who waits for the analysis.
    operation_id    uuid,
    envelope        bytea       not null,
    reason          text        not null,
    -- The spend limit that pays for the analysis.
    work            text        not null,
    attempts        integer     not null default 0,
    failing         interval    not null default interval '0',
    waiting_since   timestamptz not null default now(),
    attempted_at    timestamptz not null default now(),
    next_attempt_at timestamptz not null,
    constraint deferred_deliveries_family_check check (family in (
        'documents', 'notes_files', 'repository', 'ai_archive', 'social'
    )),
    constraint deferred_deliveries_reason_check check (
        reason in ('budget', 'operator', 'output_truncated', 'failure')
    ),
    constraint deferred_deliveries_work_check check (work in ('new', 'archive'))
);

do $$ begin if to_regclass('knowledge.deferred_deliveries_due_idx') is null then
    create index deferred_deliveries_due_idx
        on knowledge.deferred_deliveries (next_attempt_at);
end if; end $$;

do $$ begin if to_regclass('knowledge.deferred_deliveries_source_idx') is null then
    create index deferred_deliveries_source_idx
        on knowledge.deferred_deliveries (tenant_ref, source_id);
end if; end $$;

do $$ begin if to_regclass('knowledge.outbox_unpublished_idx') is null then
    create index outbox_unpublished_idx on knowledge.outbox (position)
        where published_at is null and undeliverable_at is null;
end if; end $$;

-- A removed social source is claimed once and kept as the ordering guard: an older capture that is
-- delivered after the removal must not bring the source back.
create table if not exists knowledge.social_tombstones (
    event_id uuid primary key,
    tenant_ref text not null,
    source_id text not null,
    reason text not null,
    removed_at timestamptz not null
);

do $$ begin if to_regclass('knowledge.social_tombstones_lookup_idx') is null then
    create index social_tombstones_lookup_idx
        on knowledge.social_tombstones (tenant_ref, source_id, removed_at desc);
end if; end $$;

-- Knowledge-owned blobs whose last reference was deleted. The queue row is written in the same
-- transaction as the row deletions, so a crash before the bytes are removed is healed by the next
-- drain (XR-021 CONTRACTS.md S12).
create table if not exists knowledge.blob_erasure_queue (
    digest_hex text primary key,
    deletion_id uuid not null,
    enqueued_at timestamptz not null default now(),
    constraint blob_erasure_queue_digest_check check (digest_hex ~ '^[0-9a-f]{64}$')
);

-- What the user removed from the library. The row keeps a source out: a repeated or later fact about it
-- creates nothing until the user brings it back. It names no text, title or address.
create table if not exists knowledge.removed_sources (
    tenant_ref      text        not null,
    source_id       text        not null,
    family          text        not null,
    -- When the user asked for the removal.
    removed_at      timestamptz not null,
    -- When the source could come in again: the user brought it back or sent it once more.
    brought_back_at timestamptz,
    primary key (tenant_ref, source_id, family),
    constraint removed_sources_family_check check (family in (
        'article',
        'repository',
        'social',
        'ai_archive_conversation',
        'ai_archive_project',
        'note'
    ))
);

-- A repeated analysis that the user asked for. The row is also the queue: an open one is driven until it
-- ends. One source has at most one open repeat, so a second click joins the first.
create table if not exists knowledge.reanalysis_requests (
    operation_id    uuid        primary key,
    tenant_ref      text        not null,
    source_ref_id   uuid        not null references knowledge.source_refs(source_ref_id),
    run_id          uuid        not null references knowledge.analysis_runs(run_id),
    correlation_id  text        not null,
    requested_at    timestamptz not null default now(),
    next_attempt_at timestamptz not null default now(),
    ended_at        timestamptz
);

do $$ begin if to_regclass('knowledge.reanalysis_requests_open_key') is null then
    create unique index reanalysis_requests_open_key
        on knowledge.reanalysis_requests (source_ref_id) where ended_at is null;
end if; end $$;

do $$ begin if to_regclass('knowledge.reanalysis_requests_due_idx') is null then
    create index reanalysis_requests_due_idx
        on knowledge.reanalysis_requests (next_attempt_at) where ended_at is null;
end if; end $$;

do $$ begin if to_regclass('knowledge.reanalysis_requests_run_idx') is null then
    create index reanalysis_requests_run_idx on knowledge.reanalysis_requests (run_id);
end if; end $$;

-- A question of a user about the own library. The row is also the queue: a question that was running
-- when the process ended is queued again at the next start.
create table if not exists knowledge.questions (
    question_id uuid        primary key,
    tenant_ref  text        not null,
    question    text        not null,
    families    text[]      not null,
    state       text        not null default 'queued',
    search      text,
    statements  jsonb,
    failure     text,
    retry_at    timestamptz,
    asked_at    timestamptz not null default now(),
    finished_at timestamptz,
    constraint questions_question_check check (char_length(question) between 1 and 1000),
    constraint questions_state_check check (state in (
        'queued', 'running', 'answered', 'nothing_found', 'failed', 'withdrawn'
    )),
    constraint questions_search_check check (search in ('hybrid', 'text')),
    constraint questions_statements_check check ((state = 'answered') = (statements is not null)),
    constraint questions_failure_check check (
        (state = 'failed') = (failure is not null)
        and failure in (
            'limit_reached', 'provider_unavailable', 'invalid_answer', 'search_timeout', 'expired'
        )
    ),
    constraint questions_finished_check check (
        (state in ('queued', 'running')) = (finished_at is null)
    )
);

do $$ begin if to_regclass('knowledge.questions_open_idx') is null then
    create index questions_open_idx on knowledge.questions (asked_at)
        where state in ('queued', 'running');
end if; end $$;

do $$ begin if to_regclass('knowledge.questions_tenant_idx') is null then
    create index questions_tenant_idx on knowledge.questions (tenant_ref, asked_at desc);
end if; end $$;

-- The passages that the model got for a question. A passage that the answer does not cite keeps its
-- source and loses its text when the question ends.
create table if not exists knowledge.question_passages (
    question_id   uuid     not null references knowledge.questions(question_id) on delete cascade,
    number        smallint not null,
    source_ref_id uuid     not null references knowledge.source_refs(source_ref_id),
    analysis_id   uuid     not null,
    family        text     not null,
    title         text     not null,
    -- The day when the source revision came into the library, in UTC.
    source_date   date     not null,
    content       text     not null,
    block_id      text,
    primary key (question_id, number),
    constraint question_passages_number_check check (number >= 1)
);

do $$ begin if to_regclass('knowledge.question_passages_source_idx') is null then
    create index question_passages_source_idx on knowledge.question_passages (source_ref_id);
end if; end $$;

-- The model calls for a question. The raw response is stored before it is read, and it goes when the
-- question ends, so it needs no blob.
create table if not exists knowledge.question_attempts (
    question_id     uuid        not null
        references knowledge.questions(question_id) on delete cascade,
    ordinal         smallint    not null,
    prompt_version  text        not null,
    provider        text        not null,
    model           text        not null,
    outcome         text        not null default 'requested',
    raw_response    bytea,
    validation_code text,
    error_class     text,
    created_at      timestamptz not null default now(),
    primary key (question_id, ordinal),
    constraint question_attempts_ordinal_check check (ordinal between 1 and 2),
    constraint question_attempts_outcome_check check (outcome in (
        'requested', 'failed', 'response_received', 'invalid', 'accepted'
    ))
);
