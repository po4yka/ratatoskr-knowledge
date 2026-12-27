# Knowledge interfaces

## Current process interface

The process binds two loopback listeners (XR-021 CONTRACTS.md R2-01). The operator listener
(`RATATOSKR__ADMIN__LISTEN_ADDRESS`, default `127.0.0.1:9081`) exposes only:

- `GET /live`;
- `GET /ready`, which requires both listeners bound;
- `GET /metrics`;
- `GET /version`.

The API listener (`RATATOSKR__API__LISTEN_ADDRESS`, default `127.0.0.1:8091`, the address Edge
routes the Knowledge domain API to) exposes only:

- `GET /v1/capabilities`;
- `GET /internal/search?tenant=<tenant>&q=<query>&read_state=read|unread&tag_id=<uuid>&limit=<n>&offset=<n>`;
- `GET /internal/analyses/by-source?tenant=<tenant>&family=<family>&source_id=<id>`, the analysis that search
  shows for a source;
- `GET /internal/analyses/{analysis_id}?tenant=<tenant>`, one accepted analysis with its citations;
- `GET /internal/analyses/{analysis_id}/document?tenant=<tenant>&offset=<n>`, the exact document of that
  analysis in pages ([analysis read](specs/analysis-read.md));
- `POST /internal/library/removals` and `POST /internal/library/returns`, which remove an item from the library and
  let it in again ([library removal](specs/library-removal.md));
- `POST /internal/library/reanalyses`, which has an item analysed again
  ([library reanalysis](specs/library-reanalysis.md));
- `POST /internal/user-content/command`, every change of the user content;
- `GET /internal/user-content/tags`, `GET /internal/user-content/collections` and
  `GET /internal/user-content/collection`, the lists of the [user content](specs/user-content.md);
- `GET /internal/model-usage?days=<n>`, what the models cost the whole installation, without a tenant and
  for its owner only ([model usage](specs/model-usage.md));
- `POST /internal/questions`, `GET /internal/questions?tenant=<tenant>` for the history, `GET /internal/questions/{question_id}?tenant=<tenant>` and `DELETE` of the same, a
  question of a user to the own library, answered in the background
  ([library questions](specs/library-questions.md));
- `GET /internal/channel-digest-results/{analysis_id}` when the dedicated result-reader secret is
  configured.

Every response uses `Cache-Control: no-store`. Search returns accepted analysis identity, effective
read state, and bounded page facts under an explicit tenant; the read-state command preserves
favorite and hides foreign targets as missing. These routes remain loopback-only and are consumed
through Platform's authenticated public facade defined by workspace contract
`library-search-read-state`. There is no public Knowledge HTTP route. The process accepts strict
`RATATOSKR__` configuration and a `check-config` command that does not bind a socket.

The channel-digest result route requires `Authorization: Bearer <dedicated result-reader secret>`
before it parses the UUID. Its fixed response is `{analysis_id, result_digest, recap}` under 64 KiB.
It reads only a completed `channel_recap_results` row, verifies the stored SHA-256 digest and closed
recap schema on every request, and never exports provider attempts, prompt/source content, owner
lookups, or storage metadata. Scoped absence is `404`, integrity failure is `502`, and store
unavailability is `503`; all are content-free and non-cacheable. It is an internal Knowledge-owned
read-through boundary for the channel-digest service, not a public analysis API.

## Current library interfaces

- `prepare_context` consumes canonical Document IR and keeps complete blocks in source order.
- `build_generation_request` separates fixed policy, task text, untrusted source content, and the
  generated output schema.
- `LlmProvider` is the narrow structured-generation seam. Implementations: `ScriptedProvider` (tests
  and offline default), the `OpenRouter` chat-completions adapter, and the `ControlledProvider`
  wrapper that orders budget enforcement, rate limiting, execution, usage recording, and bounded-fact
  logging. Every implementation declares a stable provider/model identity.
- `OpenRouterProvider` enforces a per-try deadline, streams responses under a byte cap, retries only
  network, rate-limit, and server faults with jittered backoff, and accepts HTTPS or loopback
  plain-text base URLs. Its credential exists only inside the authorization header and redacts itself
  in every diagnostic surface.
- `BudgetLedger` records one durable `knowledge.provider_usage` row per call that can be billed and refuses
  calls whose conservative projection would exceed the daily or monthly token or cost ceiling in UTC
  windows. New work, archive work and embeddings each have a ledger with its own ceilings; `AnalysisWork::of` decides
  between the first two from the fact.
- `RepositoryAnalysisConsumer` durably records
  `knowledge.repository_analysis.requested.v1` deliveries, preserves one pending request per
  immutable idempotency digest, and constructs a matching terminal completion or failure fact once.
  It never calls a model: the ingest worker composes provider execution through the shared rate and
  budget controls.
- `ArticlePipeline` records attempts with adapter identity, model, latency, HTTP status, and failure
  class; stores raw bytes before parsing; validates the result; and persists one accepted output.
  `FamilyPipeline` (social, archive and repository analyses) shares its attempt loop. Both resume a
  run from its durable state under a per-run advisory lock: a persisted run returns its output, a
  run whose last call failed transiently is reopened, a run left mid-call continues with the next
  call (a call killed twice fails the run), and a stored response (including one recorded on the newest attempt of a run still at
  `model_requested`) is validated again without a provider call. A delivery makes at most two provider calls and a run may spend ten, where a call that failed
  transiently is not spent, so only a run that keeps getting unusable answers is bounded.
- `BlobStore` owns content-addressed raw responses and returns contract `BlobRef` values.
- `ChannelRecapInbox` admits only `knowledge.channel_digest_recap.requested.v1`; the transport
  adapter separately verifies the `cmd.` subject and `ratatoskr-channel-digests` producer.
- `DigestSourceClient` accepts only a loopback origin and reads `GET /v1/manifests/<bare uuid>` with the
  service bearer and the three contract headers (`x-ratatoskr-owner-id`, `x-ratatoskr-digest-run-id`,
  `x-ratatoskr-manifest-digest`), all named by `ratatoskr-channel-digest-contracts`; it refuses
  redirects and probes `GET /ready` with the bearer only before the consumer is ready. A `410` from the manifest
  route means the digest service no longer holds the text (retention or withdrawal minimized it): the client
  returns `DigestSourceClientError::Gone`, and `attempt_digest_manifest` settles `manifest_unavailable` at once
  without the single retry that `Unavailable` and `Timeout` get, because a minimized manifest never comes back
  (XR-021 CONTRACTS.md R6-02 rule 5). A `404` and a `503` stay `Unavailable`.
  `verify_digest_manifest` hashes the bytes, decodes them with `ChannelDigestManifest::from_canonical_bytes`
  (which refuses anything but the canonical rendering) and checks owner, run, reference, window and
  counts against the request.
- `ChannelRecapPipeline` uses the shared provider seam and two-call budget, stores raw bytes before
  validation, and commits exactly one typed completion or safe failure through the outbox. The
  model returns `ChannelRecapModelOutput` (headline, overview, topics, notable items, warnings);
  the pipeline composes the contract versions, language, manifest digest and coverage, adds the
  `context_omitted_sources` warning when sources were omitted, and validates the composed recap.
  `execute` holds a per-run session advisory lock on a dedicated connection and resumes a run from
  its durable state; a run held by another executor is a `State` conflict.
- `SourceInbox` claims social and AI-archive deliveries; `accept_social_removed` records a tombstone,
  drops the source head and snapshots and deletes the derived rows in one transaction, and
  `is_current_head` tells a redelivery whether its analysis is still owed. A delivery replaces the
  head in the [order of revisions](specs/knowledge-ingest.md#order-of-revisions).
- `DocumentIntake` registers an extracted document under the extractor's context with the
  extractor-owned Document IR blob as provenance, creates the run once and analyses it with the
  article pipeline.
- `CaptureOperations` holds the operations that captures handed over. `DocumentIntake` ends each one with
  one report, and `cancel` records a cancel, which stops the article pipeline before its next call.
- `EventOutbox` writes completion facts, operation reports and the deletion acknowledgement to the
  transactional outbox (`acknowledge_deletion` queues it, or produces it again when it was published more than the re-arm
  window ago); `RepositoryAnalysisConsumer`
  settles a request and queues its terminal fact in the same transaction.
- `GithubReadmeClient` resolves a GitHub README reference over loopback with a bearer, refuses
  redirects and any bytes that are not the referenced digest and length.
- `delete_source`, `delete_tenant` and `execute_deletion` queue the Knowledge-owned digests of the
  deleted rows in `knowledge.blob_erasure_queue` in the deleting transaction and `collect_pending_blobs`
  removes the ones no row references; deletion never enumerates the blob root.
- `ChannelRecapRunStore::read_completed_result` joins a terminal recap run to its owned result by
  opaque result identity, revalidates digest and type, and returns only the typed projection.

`read_analysis` and `read_analysis_document` are the tenant-scoped reads behind the two analysis routes.

There are no public analysis routes. The optional recap worker opens and verifies but never creates
the fixed JetStream durable; Platform/source services remain owners of public APIs and channel data.
