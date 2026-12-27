# Ratatoskr Knowledge

`ratatoskr-knowledge` is the interpretation bounded context for Ratatoskr. It accepts source material
that other services captured, prepares a bounded prompt, validates a small structured analysis,
persists the evidence and result, and makes the result searchable.

> **Status:** article, repository, social, AI-archive, note and channel-recap analyses are
> implemented, against a scripted provider and a real `OpenRouter` adapter behind timeout, size-cap, rate, retry, cancellation, and
> budget controls, alongside a tenant-scoped full-text projection and operator-plane retrieval.
> Versioned pgvector embeddings and hybrid ranking are implemented behind an optional embeddings
> credential; lexical search remains the offline default. The optional channel-recap role consumes
> one exact pre-provisioned JetStream durable and publishes terminal recap facts, and the optional
> ingest role consumes six more (documents, social sources, AI archives, repository requests, note
> files, and note vaults). It publishes completion facts for social, AI-archive, and repository
> analyses, and one acknowledgement per deletion fact. There is no public analysis endpoint.

> [!IMPORTANT]
> Ratatoskr is in development. The API, database, and contracts keep their first version. The
> database has no migrations. [`schema.sql`](schema.sql) is the one editable schema definition.

## Implemented slice

- two Rust packages: `crates/knowledge` and `services/knowledge`;
- exact shared Document IR and identifier contract pins;
- immutable source revisions and idempotent analysis-run identities;
- monotonic run states, at most two provider calls per delivery, and at most ten spent calls per run;
- `ArticleAnalysis` with a summary and source-block-backed key points;
- deterministic complete-block context selection and a versioned prompt;
- a context of at most 100000 characters for an archived conversation, the messages before the attachments;
- a hand-written scripted provider that makes no external request;
- an `OpenRouter` chat-completions adapter with a per-try deadline, streaming response byte cap,
  transient-only jittered retry, fixed-spacing rate limiting, and cancellation-safe requests;
- a durable daily/monthly token and estimated-cost budget ledger enforced before each call, with
  separate limits for new work and for archives;
- attempts that record provider identity, concrete model, latency, HTTP status, and failure class;
- content-addressed raw-response bytes owned by Knowledge;
- structural, typed, citation, retry, repair, and replay checks;
- one transaction for an accepted result and the `persisted` transition;
- a tenant-scoped full-text projection (`knowledge.search_documents`) written inside that
  transaction with a latest-wins output guard; one projection indexes at most 300000 bytes of
  title, lead and body together (`SEARCH_TEXT_MAX_BYTES`), because PostgreSQL refuses a `tsvector`
  of 1 MiB or more and a long AI-archive conversation would otherwise fail its whole analysis;
- ranked retrieval over the projection with bounded snippets, deterministic ordering, and strict
  page bounds validated before any database work;
- deterministic versioned chunking (`article-chunks.v1`) with configurable target size and overlap;
- a scripted embeddings provider plus an `OpenAI`-compatible `/embeddings` adapter behind timeout,
  byte-cap, rate, retry, cancellation, and budget controls mirroring the chat adapter;
- pgvector storage of every vector with full model identity — provider, model, dimensions,
  chunking version, prompt version — bound explicitly at query time so versions never mix;
- a bounded background indexing step that embeds accepted analyses through the durable
  `persisted -> indexed` run transition;
- hybrid Reciprocal Rank Fusion (k=60) over equally tenant-scoped lexical and semantic legs, with
  deterministic tiebreakers and graceful fallback to pure lexical ranking without a credential;
- committed offline evaluation fixtures and a deterministic labeled report runner;
- a dormant `knowledge.channel_digest_recap.requested.v1` consumer with owner-scoped inbox
  convergence, authenticated immutable-manifest retrieval, complete-revision context selection,
  strict grounded recap validation, terminal outbox publication, and synthetic evaluations;
- a dormant ingest worker (`RATATOSKR__INGEST__ENABLED`) with one supervised consumer per durable:
  `content.document.extracted.v1` becomes a registered source, an article analysis and a searchable
  document; `social.source.captured|updated|removed.v1` and the eight `ai_archive.*` facts go
  through the durable source inbox, are analysed when they are the head of their source, and a
  removal or tombstone deletes the derived state; `knowledge.repository_analysis.requested.v1` is
  analysed with the README bytes resolved from GitHub's internal reader route;
  `notes.file.changed.v1` of a Markdown file is analysed once per `(file_id, revision)` with the
  note bytes read from the notes blob root, and a `deleted` change or
  `notes.vault.disconnected.v1` removes the derived state of the file or of every file of the
  connection; `knowledge.notes_files` orders the changes of one file by connection sequence, so an
  older change never recreates a removed file (changeset OBS-023). Completion and
  failure facts are committed to `knowledge.outbox` in the transaction that produced them and
  published once to `evt.knowledge.*`;
- a channel-recap chain that conforms to the channel-digests manifest contract (the path and the
  three headers come from the contract crate, the bytes are verified by the contract type), asks
  the model only for what a model knows (headline, overview, topics, notable items, warnings), and
  composes the language, manifest digest and coverage itself, and that resumes a run from its
  durable state under a per-run advisory lock after a kill;
- atomic, audited `delete-source` and `delete-tenant` operator jobs that remove all owned derived
  data, the inbox, tombstone, request and outbox state of the scope, and only reference-safe
  Knowledge blob bytes through a durable erasure queue;
- the [repeat of an analysis](docs/specs/library-reanalysis.md) at the request of its user;
- the [removal of one item from the library](docs/specs/library-removal.md) at the request of its user, which also keeps
  later facts about it out until the user brings it back;
- idempotent `reindex-embeddings` and `reindex-search-documents` subcommands for explicit
  regeneration after a model, chunking, or lexical-projection change;
- two loopback listeners: an operator listener with `/live`, `/ready`, `/metrics` and `/version`, and
  an API listener (default `127.0.0.1:8091`, where Edge routes the Knowledge domain API) with the
  capability document, the `/internal/search` adapter, the two reads of one accepted analysis and of
  the exact document it was made from, the user-content routes, the
  [cost report](docs/specs/model-usage.md) of the installation and an
  independently authenticated channel-recap result reader;
- [questions to the own library](docs/specs/library-questions.md) (`RATATOSKR__QUESTIONS__ENABLED`, off by default): a
  short answer in the background whose statements all cite passages of the sources of the tenant, no model call when
  nothing useful is found, and the withdrawal of an answer when one of its sources is deleted;
- tenant-scoped user content over accepted analyses: normalized tags and transactional tag merge,
  ordered collections of analysis outputs or immutable source revisions, read/favorite state,
  typed feedback, and Document-IR block anchored highlights.

The process has an optional `OpenRouter` inference credential setting. Default tests and CI do not
set it and make no live inference request.

## Data ownership

Knowledge owns only `knowledge.*` PostgreSQL objects and its blob root. The current tables are:

```text
source_refs
analysis_runs
analysis_attempts
analysis_outputs
provider_usage
repository_analysis_requests
outbox
social_tombstones
blob_erasure_queue
source_analysis_inbox
source_analysis_heads
ai_archive_object_inbox
ai_archive_tombstones
notes_files
notes_disconnections
capture_operations
budget_notices
search_projection_inputs
search_documents
embedding_chunks
embedding_failures
deletion_records
tags
analysis_taggings
collections
collection_items
waiting_sources
waiting_taggings
analysis_user_states
highlights
analysis_feedback
channel_recap_inbox
channel_recap_runs
channel_recap_manifests
channel_recap_attempts
channel_recap_results
questions
question_passages
question_attempts
removed_sources
reanalysis_requests
```

Source bytes stay with the source-owning service. Knowledge stores the immutable Document IR
identity, the source `BlobRef`, and with each accepted analysis the text that was analyzed. Raw model-response bytes stay in the Knowledge blob root under their
SHA-256 address.

## Run the process

The process needs PostgreSQL 17 with the pgvector extension and a writable blob directory. A
PostgreSQL administrator provisions the `ratatoskr_knowledge` role and installs the extension once,
before the first start, with `deploy/postgres/role.sql` (see `deploy/README.md`): pgvector is not a
trusted extension, so the service role cannot run the `create extension` statement in `schema.sql`
itself and startup fails with `permission denied to create extension "vector"` without that step. The
same file grants the role `usage` on schema `public`, where the `vector` type lives; without it
`schema.sql` fails with `type "vector" does not exist`.
These settings have finite defaults and can be changed with strict environment keys:

```text
RATATOSKR__ADMIN__LISTEN_ADDRESS
RATATOSKR__API__LISTEN_ADDRESS
RATATOSKR__STORAGE__DATABASE_URL
RATATOSKR__STORAGE__BLOB_ROOT
RATATOSKR__BLOBS__NOTES_ROOT
RATATOSKR__LIMITS__DATABASE_CONNECTIONS
RATATOSKR__LIMITS__DATABASE_ACQUIRE_TIMEOUT_MS
RATATOSKR__LIMITS__PROVIDER_TIMEOUT_MS
RATATOSKR__LIMITS__CONTEXT_CHARACTERS
RATATOSKR__LIMITS__RAW_RESPONSE_BYTES
RATATOSKR__LIMITS__SHUTDOWN_TIMEOUT_MS
RATATOSKR__LIMITS__BLOB_BYTES
RATATOSKR__PROVIDER__OPENROUTER__API_KEY
RATATOSKR__PROVIDER__OPENROUTER__BASE_URL
RATATOSKR__PROVIDER__OPENROUTER__MODEL
RATATOSKR__PROVIDER__OPENROUTER__INPUT_MICRO_USD_PER_MTOKEN
RATATOSKR__PROVIDER__OPENROUTER__OUTPUT_MICRO_USD_PER_MTOKEN
RATATOSKR__PROVIDER__OPENROUTER__REASONING_EFFORT
RATATOSKR__LIMITS__PROVIDER_MAX_OUTPUT_TOKENS
RATATOSKR__LIMITS__PROVIDER_REQUESTS_PER_MINUTE
RATATOSKR__LIMITS__PROVIDER_DAILY_TOKEN_BUDGET
RATATOSKR__LIMITS__PROVIDER_MONTHLY_TOKEN_BUDGET
RATATOSKR__LIMITS__PROVIDER_DAILY_COST_MICRO_USD
RATATOSKR__LIMITS__PROVIDER_MONTHLY_COST_MICRO_USD
RATATOSKR__LIMITS__ARCHIVE_DAILY_TOKEN_BUDGET
RATATOSKR__LIMITS__ARCHIVE_MONTHLY_TOKEN_BUDGET
RATATOSKR__LIMITS__ARCHIVE_DAILY_COST_MICRO_USD
RATATOSKR__LIMITS__ARCHIVE_MONTHLY_COST_MICRO_USD
RATATOSKR__LIMITS__CHUNK_TARGET_CHARACTERS
RATATOSKR__LIMITS__CHUNK_OVERLAP_CHARACTERS
RATATOSKR__LIMITS__EMBEDDINGS_TIMEOUT_MS
RATATOSKR__LIMITS__EMBEDDINGS_MAX_INPUT_CHARACTERS
RATATOSKR__LIMITS__EMBEDDINGS_BATCH_SOURCES
RATATOSKR__LIMITS__EMBEDDINGS_POLL_INTERVAL_MS
RATATOSKR__LIMITS__EMBEDDINGS_REQUESTS_PER_MINUTE
RATATOSKR__LIMITS__EMBEDDINGS_MAX_FAILURE_ATTEMPTS
RATATOSKR__LIMITS__EMBEDDINGS_DAILY_TOKEN_BUDGET
RATATOSKR__LIMITS__EMBEDDINGS_MONTHLY_TOKEN_BUDGET
RATATOSKR__LIMITS__EMBEDDINGS_DAILY_COST_MICRO_USD
RATATOSKR__LIMITS__EMBEDDINGS_MONTHLY_COST_MICRO_USD
RATATOSKR__PROVIDER__EMBEDDINGS__PROVIDER
RATATOSKR__PROVIDER__EMBEDDINGS__API_KEY
RATATOSKR__PROVIDER__EMBEDDINGS__BASE_URL
RATATOSKR__PROVIDER__EMBEDDINGS__MODEL
RATATOSKR__PROVIDER__EMBEDDINGS__DIMENSIONS
RATATOSKR__PROVIDER__EMBEDDINGS__PROMPT_VERSION
RATATOSKR__PROVIDER__EMBEDDINGS__INPUT_MICRO_USD_PER_MTOKEN
RATATOSKR__CHANNEL_RECAP__ENABLED
RATATOSKR__CHANNEL_RECAP__PROVIDER_MODE
RATATOSKR__CHANNEL_RECAP__DIGEST_SOURCE_BASE_URL
RATATOSKR__CHANNEL_RECAP__DIGEST_SOURCE_SERVICE_SECRET
RATATOSKR__CHANNEL_RECAP__RESULT_READER_SERVICE_SECRET
RATATOSKR__CHANNEL_RECAP__BUS_ENDPOINT
RATATOSKR__CHANNEL_RECAP__BUS_STREAM
RATATOSKR__CHANNEL_RECAP__BUS_DURABLE
RATATOSKR__CHANNEL_RECAP__BUS_SUBJECT
RATATOSKR__CHANNEL_RECAP__BUS_CREDENTIALS_FILE
RATATOSKR__CHANNEL_RECAP__ACK_WAIT_SECONDS
RATATOSKR__INGEST__ENABLED
RATATOSKR__INGEST__PROVIDER_MODE
RATATOSKR__INGEST__BUS_ENDPOINT
RATATOSKR__INGEST__BUS_CREDENTIALS_FILE
RATATOSKR__INGEST__ACK_WAIT_SECONDS
RATATOSKR__INGEST__GITHUB_README_BASE_URL
RATATOSKR__INGEST__GITHUB_README_SERVICE_SECRET
RATATOSKR__QUESTIONS__ENABLED
RATATOSKR__QUESTIONS__RETENTION_DAYS
```

`RATATOSKR__LIMITS__BLOB_BYTES` is the snapshot and blob ceiling: the largest object the blob store accepts, which holds the whole source snapshot of an AI-archive conversation or project (a fact of up to the 8 MiB broker payload, XR-021 CONTRACTS.md R5-03). It must be at least 8388608 and at least `RATATOSKR__LIMITS__RAW_RESPONSE_BYTES`, and the default is 16 MiB. `RATATOSKR__LIMITS__RAW_RESPONSE_BYTES` is only the cap on one provider HTTP response, which the provider adapter enforces before anything is stored. Startup fails when either rule is broken.

Unknown or invalid `RATATOSKR__` keys stop startup without printing their values. Without
`RATATOSKR__PROVIDER__OPENROUTER__API_KEY` the process stays offline and the real adapter cannot
make a request; without `RATATOSKR__PROVIDER__EMBEDDINGS__API_KEY` the process serves lexical
search only and performs no embedding calls. With that key,
`RATATOSKR__PROVIDER__EMBEDDINGS__PROVIDER` (`openai`, `openrouter` or `gemini`) is required;
`docs/specs/embedding-search.md` describes the providers and what a change of provider needs.
Each of the two keys also needs the prices of its model (`..._MICRO_USD_PER_MTOKEN`), because the cost
ceilings use them; `0` states a free model.
The reasoning of a model uses `RATATOSKR__LIMITS__PROVIDER_MAX_OUTPUT_TOKENS` too.
`RATATOSKR__PROVIDER__OPENROUTER__REASONING_EFFORT` limits it; `docs/specs/real-model-providers.md` gives the values.
Without `RATATOSKR__CHANNEL_RECAP__RESULT_READER_SERVICE_SECRET`, the result-reader route is not
installed. Supplying it enables only that route; it does not enable the recap worker and it is not
interchangeable with the digest-source credential used in the opposite direction.
The credential redacts itself in diagnostics and serialization and is never persisted to the
database; ordinary logs carry only bounded facts such as provider, model, outcome class, status,
token counts, and latency. Validate
configuration without opening a listener:

```bash
cargo run --locked -p ratatoskr-knowledge-service -- check-config
```

Start the listeners:

```bash
cargo run --locked -p ratatoskr-knowledge-service
```

Readiness becomes successful after the blob directory, database connection, and current schema are
ready. When channel recap is enabled it additionally requires the recap worker's bus connection and
the exact pre-provisioned durable: a missing or different durable is Knowledge's own
misconfiguration. It does not require the digest source. Whether the channel-digests API answers an
authenticated `GET /ready` is reported by the gauge `knowledge_channel_recap_source_up` (1 or 0), so
ingest and search keep serving while it is down. A recap command that arrives while the source is
down returns to the durable before a run starts, and is delivered again after the redelivery delay.
A separate probe asks the source every 5 seconds, or after 1 second doubling to 30 seconds while it
is down, and logs one warning when the source becomes unreachable and one line when it answers
again. `SIGINT` or `SIGTERM` makes readiness fail; each worker then finishes its message within the
configured shutdown bound. Readiness also requires both listeners bound.

The recap provider mode defaults to `openrouter`, which requires the
existing controlled provider configuration and spend limits; `scripted` mode answers every recap
with fixed text, is accepted only with an anonymous loopback `nats://` broker, and logs a warning
naming the mode at startup, so an operator who only sets `RATATOSKR__CHANNEL_RECAP__ENABLED=true`
cannot serve it to real users. The recap worker fetches one message at a time, acknowledges
progress every third of its ack wait while a message is being processed, and redelivers a
transiently failed message after `min(2 s * 2^(delivered-1), 60 s)`; each redelivery is counted in
`knowledge_channel_recap_redeliveries_total`.

## Ingest worker

The ingest worker is dormant unless `RATATOSKR__INGEST__ENABLED=true`. Stream and durable names are
compiled constants, provisioned by the platform and verified, never created, by the worker:

```text
ratatoskr_events / ratatoskr_knowledge_documents           evt.content.document.extracted.v1
ratatoskr_events / ratatoskr_knowledge_social_sources      evt.social.source.>
ratatoskr_events / ratatoskr_knowledge_ai_archive          evt.ai_archive.>
ratatoskr_events / ratatoskr_knowledge_repository_requests evt.knowledge.repository_analysis.requested.v1
ratatoskr_events / ratatoskr_knowledge_notes_files         evt.notes.file.changed.v1
ratatoskr_events / ratatoskr_knowledge_notes_vaults        evt.notes.vault.>
ratatoskr_commands / ratatoskr_knowledge_operation_cancels cmd.platform.operation.cancel_requested.v1
```

A document event that carries `operation_id` hands the operation of a capture over: Knowledge ends it with
`platform.operation.reported.v1` when the analysis ends, and a cancel stops it before the next paid call
([Knowledge ingest](docs/specs/knowledge-ingest.md#the-operation-of-a-capture)).

Each durable is explicit-ack, deliver-all, unlimited redelivery, with an ack wait of 120 seconds
(30 for the cancels) that Edge fixes (XR-021 S04) and that Knowledge verifies. `RATATOSKR__INGEST__ACK_WAIT_SECONDS` and
`RATATOSKR__CHANNEL_RECAP__ACK_WAIT_SECONDS` exist only to state that value (120 and 30); any other
value stops startup, because a service that disagrees with its durable never starts consuming. A
delivery from the wrong producer, without a tenant,
undecodable, of an unsupported type, or whose tenant differs from the payload owner is terminated on
first delivery, and an AI-archive tombstone for a subject that belongs only to another tenant is
terminated with the class `foreign_subject`. A failed analysis, a refused write and a provider outage
are redelivered, with no delivery budget, after `min(2 s * 2^(delivered - 1), 60 s)`, so a database
outage of any length never drops a document, a social capture, an X removal or an AI conversation;
the ingestion is applied once the database recovers. A provider outage is no exception: a call that
failed transiently is recorded and not spent, so it never counts against the run's ten spent calls, and
the run is reopened by every delivery until the provider answers. A refusal by the provider spend budget is a wait in the same way: the daily and monthly ceilings clear at their rollover or when the operator raises them, so the call is recorded as a non-spent refusal and the capture is redelivered until the window clears (the events stream keeps a message for seven days, which bounds a very long refusal). A provider answer that only an operator can fix is a wait too (XR-021 CONTRACTS.md R5-08 rule 1): a rejected credential, an exhausted balance or a withdrawn model is recorded as a non-spent attempt and redelivered, logged with the class `provider_operator_action`, until the operator fixes it. Each redelivery is counted by the label-free
`knowledge_ingest_redeliveries_total` on the operator listener, and from the second delivery on it
logs the family, the class and the delivery count, never content. A delivery that can never succeed
(a response that stayed invalid, a permanent provider failure, a source the schema cannot hold) is
terminated at its first delivery with a closed class. Repository requests keep a budget of five
deliveries for a plain transient fault only (a transient provider failure, a timeout, a held run, an
invalid response, an unavailable README), because their terminal delivery settles a
`knowledge.repository_analysis.failed.v1` fact so the requester is told. A repository request waits
like the other families when the provider rejects the credential, has an empty balance, withdrew the
model or refuses a spend-budget call (XR-021 CONTRACTS.md R6-01): it is redelivered at every delivery,
never settles a failed fact, and GitHub keeps the request pending until the completed fact arrives.
A redelivered tombstone also drains the blob erasure queue
before it is acknowledged, so a delivery that committed the row deletion and then failed finishes
the byte erasure. A redelivery whose inbox
row was committed before the analysis ran resumes the analysis when that delivery is still the head
of its source; a delayed older delivery is kept as a receipt and never regresses the head. Deliveries
of one source are ordered by the event id, a UUIDv7 that the producer mints when it writes the fact (a
post without a text never replaces one with a text). The import time of an archive orders nothing: the
re-announcement of a conversation after a privacy deletion names the earliest retained archive and
still replaces the stale head, and removes the analyses of the earlier revisions at once
([AI archive analysis](docs/specs/ai-archive-analysis.md#deletion)). An older delivery is kept as
historical. The
analysis revision is keyed by the content digest, so a changed digest is analysed again and an
unchanged one is not. A source is searchable as its head only: when the head revision is analysed,
the search documents and projection inputs of its superseded revisions are removed in the same
transaction (the analyses themselves stay as history), so the text a deleted export wrote stops
being served.

Deletion facts are acknowledged (XR-021 CONTRACTS.md R5-11, the owner's stream policy). The events
stream drops its oldest message at 7 days or 1 GiB and a producer marks a deletion fact published at
the broker acknowledgement, so Knowledge answers every `ai_archive.subject.tombstoned.v1` and
`social.source.removed.v1` with one `knowledge.deletion.acknowledged.v1` (family, owner, a subject
reference, the acknowledged event id and an outcome; ids only, never content) through its outbox. The
acknowledgement is queued only after the rows are deleted and `collect_pending_blobs` succeeded in the
same handler pass, so it means the content is gone; while blob erasure fails the delivery is
redelivered and nothing is acknowledged. A tombstone for a subject Knowledge never held is `applied`
(nothing to delete, the tombstone is recorded), and one whose subject belongs only to another owner is
`refused` with the refusal `foreign_subject`, terminated, and its data stays for an operator to look
at. A message that cannot be attributed (undecodable, wrong producer, no tenant) is terminated and
not acknowledged. The message id is derived from the acknowledged event id; a repeat of an
applied fact re-arms the row (it is published again, under the same message id) when it was last
published more than one minute earlier, which is how an acknowledgement the stream dropped is
produced again when the producer re-sends. A repeat inside the minute changes nothing. The broker
collapses a repeated message id inside the 120 second duplicate window of the events stream, so the
re-send of a producer is what reaches it after that window. A failure to queue the acknowledgement is
a retry, never a silent success. `deploy/nats/identity.conf` lets the Knowledge identity publish
`evt.knowledge.deletion.acknowledged.v1`; it stays byte-equal to Platform's stanza.

The provider failure classes recorded on an attempt, and what the ingest worker does with each:

| HTTP status or cause | Class | Provider error | Redelivered |
|---|---|---|---|
| 408 | `timeout` | transient | yes, and retried once inside the drive |
| 429 | `rate_limited` | transient | yes, and retried once inside the drive |
| 500 to 599 | `server_error` | transient | yes, and retried once inside the drive |
| connection fault | `network` | transient | yes, and retried once inside the drive |
| 401, 403 | `auth_error` | operator action | yes, without spending a call |
| 402 | `payment_required` | operator action | yes, without spending a call |
| 404 | `model_unavailable` | operator action | yes, without spending a call |
| spend ceiling | `budget_exhausted` | budget exhausted | yes, without spending a call |
| one call larger than a whole spend ceiling | `budget_exhausted` | above ceiling | yes, without spending a call; a restart with a higher ceiling lets it through |
| 200 with `finish_reason` `length` at the output bound | `output_truncated` | output truncated | no repair; one paid call a day, and one after a restart |
| 200 with `finish_reason` `length` below 90 % of the bound | `provider_truncated` | transient | yes, and retried once inside the drive |
| other 4xx, malformed envelope | `request_invalid` | permanent | no, rejected at the first delivery |
| response above `RATATOSKR__LIMITS__RAW_RESPONSE_BYTES` | `size_limit` | permanent | no, rejected at the first delivery |

`knowledge.analysis.completed.v1`, `knowledge.ai_archive_analysis.completed.v1`, the two
repository facts, the two channel recap facts and the deletion acknowledgement are rows of
`knowledge.outbox`, committed with the state change that produced them. The relay publishes each to
`evt.<type>` with `Nats-Msg-Id` equal to the message id, so a crash between the broker's
acknowledgement and the `published_at` update republishes a message the broker drops. A fact that is
larger than the broker accepts is marked `undeliverable_at` and does not hold back the others.
A note change reads its bytes from `RATATOSKR__BLOBS__NOTES_ROOT`, the notes blob root that
`ratatoskr-notes` owns, read-only. Knowledge refuses a note above `RATATOSKR__LIMITS__BLOB_BYTES`
(class `note_too_large`) and checks the length and the SHA-256 digest of the bytes against the
event. An absent blob, a wrong length or digest and an unset root are redelivered with the class
`notes_blob`, because the notes service can still write the blob. A note that is not UTF-8
(`note_encoding`) or longer than 32000 characters (`note_too_long`) is refused whole at its first
delivery; the run records the cap in its context builder version,
`note_context_v1-max-characters-32000`, and the context carries the note text as one JSON string.
A file that is not `text/markdown` is acknowledged with no run, and a note renamed to another media
type leaves the search. The note analysis is `note_analysis_v1` with the prompt `note_prompt_v1`;
the fixture provider does not answer it. `RATATOSKR__BLOBS__NOTES_ROOT` must be an absolute path.

The ingest and recap workers share one connection and one outbox relay
(`ratatoskr-service-runtime`), so when both are enabled their `BUS_ENDPOINT` and
`BUS_CREDENTIALS_FILE` keys must be equal. `/ready` additionally requires every enabled consumer to
be verified and connected and the relay to be able to publish. The process waits for a bus that is
down at startup. A worker that ends for any reason before shutdown is logged, makes readiness fail
and starts again after a delay; the process keeps running.

`RATATOSKR__INGEST__PROVIDER_MODE=fixture` is accepted only with a loopback broker. It answers the
article analysis with the document's first paragraph so a captured URL is searchable without an
inference credential, and it answers no other family.

## Internal channel-recap result surface

`GET /internal/channel-digest-results/{analysis_id}` is installed on the loopback API listener
only when the dedicated result-reader secret is configured. It accepts `Authorization: Bearer
<secret>` and one UUID from the published recap completion fact. A successful response contains
only `analysis_id`, its exact SHA-256 `result_digest`, and the closed typed `recap`; it is bounded to
64 KiB and uses `Cache-Control: no-store`. Missing, incomplete, failed, foreign-family, and random
identifiers are all the same scoped `404`. Stored digest/schema failure is `502`; database
unavailability is `503`; no failure returns partial recap content.

For deployment, keep the listener on loopback and inject this secret from the service secret source
into Knowledge and the channel-digest reader only. Rotate it by installing a new value in both
secret sources, restarting Knowledge first and its reader second, and probing a random UUID: the
new credential must receive scoped `404` while the old credential receives `401`. Rollback reverses
the consumer first, then Knowledge. Never print either value or pass it on a command line captured
by process listings.

## Internal user-content surface

`POST /internal/user-content/command` accepts a bounded JSON command with a required `tenant`.
Supported operations are `create_tag`, `rename_tag`, `merge_tags`, `delete_tag`, `tag_analysis`,
`untag_analysis`, `create_collection`, `rename_collection`, `delete_collection`,
`add_collection_item`, `move_collection_item`, `remove_collection_item`, `set_analysis_state`,
`set_read_state`, `set_favorite`, `record_feedback`, and `create_highlight`. `set_read_state` changes
only the effective read state and `set_favorite` only the favorite. `GET /internal/user-content/tags`, `/collections` and `/collection` list the
tags, the collections and the items of one collection in pages
([user content](docs/specs/user-content.md)). All responses use `Cache-Control: no-store`; a foreign
identifier is reported as the same scoped absence as a missing one.

`GET /internal/search` requires `tenant` and accepts optional `q`, `read_state=read|unread`,
`tag_id`, `limit`, and `offset`. It returns the accepted `analysis_id`, effective `read_state`, and
`has_more`; a missing state row is unread. Tenant, state and tag filtering happen before ranking and
pagination. This is a loopback adapter for Platform, not a public client API. Its fleet-visible
contract is `docs/specs/library-search-read-state.md` of `ratatoskr-workspace`.
`GET /v1/capabilities` is the bounded loopback document Platform samples; it names both
`library.search` and `library.read_state`, and a partial document is not sufficient for either
public capability. It names `library.ask` as well when questions are enabled.

Highlights include only source revision identity, a stable Document IR block id, Unicode-scalar
offsets, and style (`yellow`, `green`, `blue`, `pink`, `purple`, or `underline`). The command
validates supplied Document IR against the accepted analysis source digest and does not persist
the supplied block text. Source and tenant deletion receipts include dependent user-content rows.

This first slice intentionally excludes multi-user collaboration and invites, public collection
links, saved searches, goals or streaks, highlight rebasing, and import of legacy user content.

## Development

[`DEVELOPMENT.md`](DEVELOPMENT.md) is the exact local and CI gate. Database tests create disposable
databases from `schema.sql`; wire-format contract tests run against recorded fixtures and a local
fake transport, never the live API. To spend real credit deliberately, run the manual smoke check:

```bash
RATATOSKR__PROVIDER__OPENROUTER__API_KEY=... \
  RATATOSKR__PROVIDER__OPENROUTER__MODEL=openai/gpt-oss-20b \
  RATATOSKR__PROVIDER__OPENROUTER__INPUT_MICRO_USD_PER_MTOKEN=... \
  RATATOSKR__PROVIDER__OPENROUTER__OUTPUT_MICRO_USD_PER_MTOKEN=... \
  cargo run --locked -p ratatoskr-knowledge --example live_openrouter_smoke
```

`--example live_model_check` needs no database. It checks the configured model and the embeddings provider
with the evaluation cases and one case for each family, and prints no content (`docs/specs/real-model-providers.md`, "Live check").

`--example live_question_check` asks the invented library of `crates/knowledge/fixtures/questions/` with the
configured models. It needs a test database, stops itself below 0.18 US dollars and prints the answers
(`docs/specs/library-questions.md`, "Live check").

The committed result schema is
[`schemas/article-analysis.v1.schema.json`](schemas/article-analysis.v1.schema.json), and prompt
artifacts are under [`prompts/article-analysis.v1`](prompts/article-analysis.v1).
The rules that several prompts share are under [`prompts/shared`](prompts/shared).
The recap prompt is independently fixed under
[`prompts/channel-digest-recap.v1`](prompts/channel-digest-recap.v1); source labels and untrusted
complete revisions remain separate request fields, and external fetch is always disabled.

## Offline evaluation and operator jobs

The default quality gate never calls a live provider. It scores the committed, non-sensitive source
fixtures and recorded response sets, grouping results by provider/prompt label:

```bash
cargo run --locked -p ratatoskr-knowledge --example eval_harness
cargo run --locked -p ratatoskr-knowledge --example channel_recap_eval
```

Operator jobs use the configured database and blob root. `delete-source` removes every revision of
the logical source, and `delete-tenant` removes all owned source revisions. Both print a per-table
receipt and create a deletion audit record in the same database transaction. Their owned raw-output
blobs are removed only after reference checks; externally owned source blobs are never removed.

```bash
cargo run --locked -p ratatoskr-knowledge-service -- delete-source <tenant> <owner_context> <document_id>
cargo run --locked -p ratatoskr-knowledge-service -- delete-tenant <tenant>
```

Reindex jobs accept no scope, `--tenant <tenant>`, or `--tenant <tenant> --source-doc
<owner_context>:<document_id>`. They print committed source progress in source-id order followed by
totals. A rerun converges without rewriting unchanged rows; an interrupted run resumes from durable
per-source work. Embedding reindex requires a usable embeddings configuration and otherwise fails
before opening the database.

```bash
cargo run --locked -p ratatoskr-knowledge-service -- reindex-search-documents [--tenant <tenant> [--source-doc <owner_context>:<document_id>]]
cargo run --locked -p ratatoskr-knowledge-service -- reindex-embeddings [--tenant <tenant> [--source-doc <owner_context>:<document_id>]]
```

## Boundaries

Knowledge does not fetch web pages, run Chromium, synchronize provider accounts, execute Git, own
source records, accept public analysis requests, or expose retrieval anywhere but the loopback API
listener's `/internal/search` (default `127.0.0.1:8091`, never the operator listener). It accepts
the internal, contract-bound repository-analysis request on the ingest worker's
`ratatoskr_knowledge_repository_requests` durable, analyses the repository README it fetches from
GitHub's loopback byte endpoint, and publishes the completion or failure fact through the
transactional outbox; the worker is dormant unless `RATATOSKR__INGEST__ENABLED=true`. Real `OpenRouter`
inference runs through the library adapter that the recap and ingest workers use.

## Workspace integration

`ratatoskr-workspace` pins this repository as `repos/knowledge` (profiles `core`, `social` and
`ai-archive`) together with the producers and contracts it consumes, and its harness checks the
parts of this repository that other services depend on: `deploy/nats/identity.conf` against the
KNOWLEDGE stanza of Platform's ACL, the eight durables this service verifies against the table Edge
provisions, and the ports in `deploy/systemd/knowledge.conf.example` against the deployment target.
The workspace's Telegram library profile starts Knowledge for search and read-state; it needs Docker
and has not been run for this snapshot. The native cross-service smoke of changeset XR-021 passed for
ingestion from the extractor and the AI archives, the channel-digest recap, social captures, privacy
deletion with tombstone delivery, and the repository analysis loop, with a loopback fake in place of
the model provider. The changeset record in `ratatoskr-workspace` names the commits it ran against.
This repository remains independently buildable and testable.
