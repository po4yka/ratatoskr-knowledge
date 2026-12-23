# Knowledge engineering rules

> Last reviewed: 2026-12-23

This file holds the detailed rules that [`../AGENTS.md`](../AGENTS.md) points to. Read the section for
the part you change. `README.md` and `INTERFACES.md` say which parts exist today.

## Runs and state

- Implement execution as explicit persisted state, never only as in-memory graph state, and do not
  bring in a workflow framework to hide it. The states are `queued`, `context_prepared`,
  `model_requested`, `response_received`, `schema_validated`, `repaired`, `persisted`, `indexed`,
  `completed` and `failed`. Failure, cancellation, retry and supersession are explicit facts.
- Persist external request IDs and idempotency keys. A progress event is monotonic or carries a
  sequence.
- Separate a transient provider or network failure from a permanent contract or content failure. The
  table in `README.md` (section Ingest worker) gives the class and the disposition of each one.
- Persist the raw response before parsing when policy permits.
- Bound repair attempts and record each one with its own usage and diagnostics.
- A new version of a source, prompt, contract or model gives a new run. Keep the earlier result
  according to the retention policy, and keep it available while the new run fails.
- Tie every run to the source ID and its owner, the normalized content hash, the source blob or stable
  document reference, the source schema version, the extraction or archive revision, the selected
  blocks, and the contract, prompt and model versions. A summary without a source hash and provenance
  is incomplete.

## Contracts, prompts and context

### Analysis contracts

- Each family (article, repository, social, AI archive, note, channel recap) has its own typed
  contract. Do not merge them into one vague summary object.
- A contract defines its purpose and source types, required and optional fields, provenance,
  maximum lengths and cardinalities, the behaviour of unknown values, the meaning of confidence or
  uncertainty, and its validation, repair and compatibility policy.
- Use structured fields where later behaviour depends on them. Keep a narrative only where the
  product needs one. Do not add a field such as `data`, `insights` or `metadata` without a precise
  schema and an owner.

### Validation

- Keep the JSON Schema generated from, or equal to, the canonical typed contract.
- Validate raw output before you deserialize it into a trusted type. Reject unknown fields where the
  contract is strict, and keep them only through an explicit extension mechanism.
- Bound strings, arrays, nesting and numeric ranges. Resolve every citation against the supplied
  context.
- Record a validation error as a code, without private content.

### Prompts

- A prompt is a reviewed file under `prompts/` or a typed definition, with a stable ID and version.
  Record the exact version and the model settings for each run.
- Keep system policy, task instructions, source content and result data in separate fields. Do not
  concatenate them without control. Provider-specific formatting stays in the adapter.
- State the grounding and output-schema requirements. Never put a secret or a private infrastructure
  detail in a prompt.
- Delimit source text, and tell the model that it is evidence. Give an analysis request no privileged
  tool unless a separate review approved that use. Record a suspicious instruction pattern only when
  that is useful and safe for privacy.
- An analysis is not an authorization boundary.

### Grounding

- Link claims or sections to source blocks where the contract supports it. Do not cite content that
  the supplied revision does not contain. Keep the attribution to the provider and the source.
- Repository analysis cites README or code evidence. Article analysis cites Document IR blocks. Social
  analysis keeps the post apart from an external article it links to. AI-archive analysis names the
  conversation and the message revision.
- Keep quoted text within product and copyright limits.

### Context preparation

- Preparation is deterministic and versioned. Record the selected IDs, their order, token estimates,
  truncation and omitted sections.
- Keep titles, authorship, timestamps and provenance apart from the body text.
- Do not truncate silently when that changes the meaning. Use a hierarchical or map/reduce strategy
  only when its merge rule is explicit and tested.
- Key a cached context by the source hash and the preparation version.

## Providers and budgets

- An adapter owns the translation of requests and responses, authentication, provider request IDs,
  rate-limit and retry metadata, safe error normalization, usage extraction and structured-output
  capabilities. It does not own analysis policy, prompts, persistence or indexing.
- `LlmProvider` in `crates/knowledge/src/provider.rs` is the narrow interface. No SDK type of a
  provider appears in a public or domain contract.
- Give every inference path a model allowlist, input and output token limits, a run timeout, retry and
  repair limits, per-user, per-account and global concurrency, a daily or monthly usage policy where
  required, a batch size with backpressure, and defined cancellation.
- Record usage with estimated or actual cost, and keep prompt text out of metrics.
- A cheaper or faster model still needs contract-validity and quality evaluation. Do not call a model
  better without an evaluation of the task.
- Follow the data-handling configuration of the provider and model, and document it.

## Indexing and search

- PostgreSQL full-text search with pgvector and hybrid ranking is the default. Do not add Qdrant or
  another external index to the default path without benchmark and operational evidence and a design
  for the adapter and its consistency.
- An embedding row names the source or analysis hash, the embedding model, its version, and the
  version of the chunk boundaries and normalization.
- Changed content creates a new index revision or a deterministic replacement, never an ambiguous
  partial update. A change of embedding model needs coexistence or a controlled backfill.
- Indexing can always be rebuilt from persisted source and analysis data.
- Deletion and tombstones in the index follow the owner's authority and the retention policy.
- Keep the ranking configuration in tested code, not in ad hoc SQL. Ranking is separate from access
  control.
- A result returns its source type, provenance, revision and stable source ID. Define how stale a
  result may be while the index lags the source.
- Counts, autocomplete and diagnostics must not reveal a title or snippet of an unauthorized source.
- A link between records of different providers stays explainable, and it never merges them into one
  authoritative object.

## Deletion, events and privacy

- Store a stable reference to a source object. Copy a provider record only with a reason for the
  projection. Keep raw response blobs apart from validated projections.
- Cleanup must not remove the only evidence that reproduces an analysis. A privacy deletion is the
  exception: it removes all derived state of its scope.
- A source that is missing from a partial synchronization is not deleted.
- Use the canonical contracts, the transactional outbox, inbox deduplication, and correlation and
  causation IDs. An event carries result references and user-safe metadata, never a private prompt or
  a raw response. [`ARCHITECTURE.md`](ARCHITECTURE.md#16-commands-and-events) lists the live subjects.
- Raw prompts, raw responses and archived conversations need explicit access control and retention.
  Keep inference credentials encrypted or in a protected file.
- Redact a secret found in source material when a contract permits it. Do not silently alter a
  canonical source record.
- Keep operational diagnostics apart from user content.
- Telemetry covers queue and transition latency, provider latency and failure class, tokens and cost,
  validation and repair rates, truncation and chunk counts, indexing lag and failures, search latency
  and path, and correlation, source and analysis IDs in a non-sensitive form. Labels are bounded.

## Evaluation and tests

- A relevant change has tests for: transitions and idempotency; contract and schema validation;
  adapters with recorded or synthetic fixtures; prompt snapshots; prompt injection and malformed
  output; deterministic context; citations; retry, timeout, cancellation and budgets; embedding and
  chunk versions with backfill; equal authorization on the lexical and vector paths; event replay; and
  hybrid ranking on representative corpora. [`TESTING.md`](TESTING.md) describes the present coverage.
- Do not use equal wording as the only assertion about model quality. Evaluate contract validity,
  grounding, missing fields, unsupported claims and usefulness for the task.
- A change to a prompt, model, ranking or chunking needs evaluation evidence. A prompt change that can
  alter persisted output also needs a new prompt version.
- Separate a prompt or contract change from unrelated infrastructure work, so that an evaluation
  measures one cause.
- Never commit a real private conversation, provider export, prompt or response.
