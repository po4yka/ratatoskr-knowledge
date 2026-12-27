# Knowledge data model

## Current owned schema

[`../schema.sql`](../schema.sql) is the one editable and idempotent schema definition. It creates
only `knowledge.*` objects:

- `source_refs` stores an immutable tenant-scoped Document IR revision, its digest, and the
  source-owner `BlobRef`; a tenant has at most one row per content digest for the owner context
  `ratatoskr-extractor` (the partial unique index `source_refs_document_digest_key`, XR-021
  CONTRACTS.md R5-02 rule 4), whatever document id an event carries, and a second event with an
  equal digest reuses the first row; Knowledge's own snapshots keep the identity key, which
  includes the archive id;
- `analysis_runs` stores the complete source, contract, prompt, context-builder, and model-policy
  identity plus its monotonic state, and the `failure_code` of a document that was refused before a call;
- `analysis_attempts` stores the ordered calls of a run, at most two per delivery and ten spent per run
  (a call that failed transiently or that an operator must fix is not spent), with a closed reason and
  outcome vocabulary, safe request metadata, token counts, validation code, adapter identity, concrete
  model, measured latency, HTTP status, closed failure class, and a Knowledge-owned raw-response
  `BlobRef`;
- `analysis_outputs` stores the accepted typed JSON, its raw-response reference and the exact document that
  was analyzed, as ordered blocks ([analysis read](specs/analysis-read.md));
- `provider_usage` records one row per provider call that can be billed, with purpose (inference for
  new work, question, archive or embeddings), provider, model, input and output
  tokens, estimated cost in micro-US dollars, and recording time, indexed for UTC day and month
  windows that back the pre-call spend ceilings, and by time for the [report](specs/model-usage.md). No row is
  removed later, except the one of a call that was not billed.
- `channel_recap_inbox` deduplicates transport and semantic owner/run/manifest requests;
- `channel_recap_runs` carries monotonic manifest, context, provider, persistence, and terminal
  states plus the immutable analysis identity;
- `channel_recap_manifests` stores the verified canonical manifest projection and its exact digest;
- `channel_recap_attempts` records at most two raw-response-first provider attempts. One may end
  `interrupted` when the process stopped while its provider call was in flight;
- `channel_recap_results` stores one grounded typed recap and exact coverage;
- `source_analysis_inbox` and `source_analysis_heads` claim social and AI-archive deliveries and keep
  the head of each source (the delivery with the greatest event id, where a post with a text goes before
  one without; superseded
  revisions keep their analyses but leave `search_documents` and `search_projection_inputs` when the
  head revision is analysed); `ai_archive_object_inbox` keeps import, project and artifact receipts.
  A delivery that is no head, no tombstone and does not wait is deleted after 8 days;
  `ai_archive_tombstones` and `social_tombstones` are the ordering guards that stop a delayed older
  delivery from resurrecting a deleted source;
- `repository_analysis_requests` keeps one pending request per idempotency digest, with the content digest of its source
  revision and the time that orders the revisions of one repository, together with the
  inbound event it came from, so its terminal fact carries the right correlation and causation;
- `notes_files` orders the changes of one note file by connection sequence, and `notes_disconnections`
  records a removed vault connection, so a late change never recreates a removed note;
- `capture_operations` holds one row for each operation that a capture handed over or that a user
  cancelled: the run it waits for, the cancel, the reported status and the time of its
  `analysis_ready` notification. The row outlives the run, and
  only a tenant deletion removes it;
- `budget_notices` holds, for each tenant, limit and ceiling, the window for which the tenant was told
  last that the ceiling is reached. Only a tenant deletion removes it;
- `questions` holds the questions of the users to their own library and is also the queue of their worker;
  `question_passages` holds what the model got for each, with a reference to the source revision, and
  `question_attempts` its calls, with the raw response until the question ends. They stay until the user deletes the
  question or its tenant goes, or for the retention time when one is set, and the deletion of a source withdraws the answers that used it
  ([library questions](specs/library-questions.md));
- `deferred_deliveries` holds the envelope of each ingest delivery that waits for a spend budget or an operator, with
  its source, the operation of a waiting user, the reason, the spend limit that pays (`work`)
  and the time of the next attempt. Its message is acknowledged, so the row alone brings the
  analysis back. It goes when the handler finished, and with every deletion of its source;
- `waiting_sources` and `waiting_taggings` hold the favorite and the tags of an archived conversation or project whose
  analyses a deletion removed, until search shows its next analysis. A waiting place of a collection stays in
  `collection_items` with `waiting_source_id`. All of them hold only ids and times;
- `removed_sources` holds the identity of each source that the user removed from the library, with the times of the
  removal and of the return, and keeps later facts out ([library removal](specs/library-removal.md)). Only a tenant
  deletion removes a row;
- `reanalysis_requests` is for the repeats that a user asks for: one row for each operation, with the run that it
  waits for and the time of the next attempt ([library reanalysis](specs/library-reanalysis.md)). A row stays after its
  end, and goes with its source;
- `outbox` holds every message that Knowledge publishes, as a complete event envelope: the completion
  and failure facts, the operation reports and the deletion acknowledgements, committed with the state change that produced
  them. It is the outbox table of `ratatoskr-service-runtime` with one more constraint, the closed
  list of subjects. `message_id` is derived from a natural key of the fact, so the same fact has one
  row. The relay deletes a published row after 7 days, and no table refers to one;
- `blob_erasure_queue` holds the Knowledge-owned digests of deleted rows until no row references
  them and the bytes are removed. Deletion never enumerates the blob root.

## Constraints

The complete analysis identity is unique. Attempt ordinals are unique per run and start at one. A partial unique index permits one accepted output per run. Expected-state updates prevent a
replay from moving a terminal run backwards.

The accepted output insert and transition to `persisted` use one transaction. A replay changes a
persisted run to `completed` and returns its existing output without a provider call.

No table writes another schema or has a foreign key to another service. Channel post bodies remain
owned by the digest service; the verified manifest is bounded analysis evidence, not a cross-schema
copy or acquisition authority.
