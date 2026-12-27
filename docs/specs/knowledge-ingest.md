# Knowledge ingest

How Knowledge consumes the events of the other services, runs one analysis for each source revision, and
publishes its own facts. The operator sees the counters and the log; the producers see the acknowledgements.

## Consumers

The stream is `ratatoskr_events`. Edge creates the durables; Knowledge verifies them and never creates one.

| Durable | Subject | Producer |
|---|---|---|
| `ratatoskr_knowledge_documents` | `evt.content.document.extracted.v1` | `ratatoskr-extractor` |
| `ratatoskr_knowledge_social_sources` | `evt.social.source.>` | `ratatoskr-x`, `ratatoskr-instagram`, `ratatoskr-threads` |
| `ratatoskr_knowledge_ai_archive` | `evt.ai_archive.>` | `ratatoskr-chatgpt`, `ratatoskr-claude` |
| `ratatoskr_knowledge_repository_requests` | `evt.knowledge.repository_analysis.requested.v1` | `ratatoskr-github` |
| `ratatoskr_knowledge_notes_files` | `evt.notes.file.changed.v1` | `ratatoskr-notes` |
| `ratatoskr_knowledge_notes_vaults` | `evt.notes.vault.>` | `ratatoskr-notes` |

The stream `ratatoskr_commands` holds one more durable, `ratatoskr_knowledge_operation_cancels`, with the subject
`cmd.platform.operation.cancel_requested.v1`, the producer `ratatoskr-platform` and an ack wait of 30 seconds. It
is read whenever the ingest is enabled, so the ingest is not ready without it.

- Every NATS connection uses the inbox prefix `_INBOX_knowledge`. The Knowledge stanza of the broker ACL
  allows a subscription to that prefix and to nothing else, so a client on the default `_INBOX` gets no reply.

Tests: `services/knowledge/tests/ingest_bus/authorized.rs`.

## Documents

- A `content.document.extracted.v1` event is accepted only from the extractor and only with a tenant. The
  document blob of the extractor becomes the source reference, and the article analysis makes the document
  searchable.
- For the owner context `ratatoskr-extractor` a tenant has at most one `source_refs` row per content digest,
  whatever `document_id` the event carries. The database enforces it.
- A second event with the same tenant and digest is `AlreadyAnalysed`: it creates no source, run or search
  entry. When it has another `document_id`, the search entry keeps the first one.
- Two tenants with the same digest keep their own rows. A snapshot that Knowledge owns keeps its full
  identity, so two archives can hold the same digest.

## The operation of a capture

- `operation_id` in `content.document.extracted.v1`, `social.source.captured.v1` or `social.source.updated.v1` hands the
  operation of a capture over. Knowledge then ends it with one `platform.operation.reported.v1`. An event without the
  field is reported nowhere, and Knowledge never takes an operation from the correlation or the causation.
- The rules are the same for a document and a post, and the text of a warning names the one that was captured. No report
  carries a stage.

| What happened | Status | Result or warning |
|---|---|---|
| The analysis is accepted, also when it existed before | `succeeded` | `knowledge.analysis`, `analysis:<uuid>` |
| The analysis will not come | `partially_succeeded` | one warning of the next table |
| The analysis waits for a spend budget, an operator or another output bound | `partially_succeeded` | warning `knowledge.analysis.deferred` |
| The operation was cancelled | `cancelled` | none |

| Warning | Cause |
|---|---|
| `knowledge.analysis.document_empty` | the document has no block |
| `knowledge.analysis.document_too_large` | no block fits the context limit |
| `knowledge.analysis.post_without_text` | no known revision of the post has a text; white space is none |
| `knowledge.analysis.source_removed` | the post was removed, and the capture is not newer than the removal |
| `knowledge.analysis.provider_refused` | the provider refused the call for good |
| `knowledge.analysis.answer_invalid` | the answer was invalid after its repair, or too large |
| `knowledge.analysis.failed` | any other permanent failure |

- `knowledge.analysis.deferred` is the only code that promises a later analysis.
- The id in `analysis:<uuid>` is the one that search returns and the [analysis read](analysis-read.md) takes.
- A deferred analysis still comes: the delivery [waits in the database](deferred-deliveries.md), and its end is not reported again. The
  user gets one `analysis_ready` notification instead, with the operation and the analysis. The row of the
  operation records it, so a later delivery raises no second one. Several operations that waited for one analysis share
  one notification, which names the first of them.
- Any other failure that a later delivery can fix leaves the operation running.
- When the analysis failed for good and the user sends the same page or post again, the new operation gets a new run and
  its own provider calls. The same operation again, and a delivery without one, make no further call.
- A [repeat](library-reanalysis.md) that the user asked for has an operation too, with its own ends.
- A cancel is recorded in `knowledge.capture_operations`. The delivery of the cancelled operation makes no further
  provider call. A call in flight is not aborted: its answer is stored, not used, and the operation ends after it.
- When no call runs, the cancel is confirmed at once and not at the next delivery.
- A cancel stops its own operation and not the run. Another capture of the same document or post continues the run,
  and uses a stored answer without a second call.
- A cancel that arrives before the document or post is recorded and not reported. When it arrives, it is registered, no
  call is made, and `cancelled` is reported.
- A cancel of an operation that Knowledge does not know is recorded and not answered, because another service may
  run it. A cancel after the report, or for another owner, changes nothing. The one exception is a deferred analysis:
  the cancel ends its wait, without a second report.
- The report and the row that says it was made commit together, so a redelivery reports nothing twice.

- A post that was captured again has one analysis for each content digest. A delivery with an operation always ends it
  with the current revision of the post, also when a newer capture came first. So the same digest makes no second call,
  and an operation whose post still waits or runs ends when that analysis does.

Tests: `services/knowledge/tests/ingest_bus/capture_operation.rs`,
`services/knowledge/tests/ingest_bus/social_operation.rs`.

## Order of revisions

- For one post, one archived conversation and one archived project, the delivery with the greatest event id is the head.
  The id is a UUIDv7 that the producer mints when it writes the fact, and each fact describes the source as it stands
  then.
- The other times order nothing. `captured_at` can come from the clock of a browser. `imported_at` is the time of the
  archive that a fact names, and a fact that repairs a conversation after a deletion names the earliest archive that
  is left.
- A delivery that becomes the head is `AcceptedCurrent` and is analysed. An equal digest moves the head too, but it
  is the same revision and is not analysed again.
- A post without a text never replaces a head with one, and a post with a text always replaces a head without one,
  whatever the event ids say. The event id decides between two posts of the same kind.
- An older delivery is `AcceptedHistorical` and leaves the head unchanged. A repeated event is a duplicate. An older
  social delivery is not analysed. When it has an operation, or when it is a repeat, for example one that waited in the database, it sees to the analysis of the head instead.
- A source is searchable as its head only: the content digest and the archive of the head delivery. The analysis of the
  head removes the search entries and projection inputs of the other revisions in the same transaction. A revision that is stored after the head moved does not
  become searchable. The analyses of older revisions stay.
- After the deletion of an archive, the archive service announces a conversation or a project again without the deleted
  part. When Knowledge admits that fact, everything that was derived from the earlier revisions goes in the same
  transaction, before the new analysis runs. [AI archive analysis](ai-archive-analysis.md#deletion) describes it.

## Removals

- `social.source.removed.v1` deletes the heads, inbox rows, search entries and analyses of the source, and
  leaves a tombstone. It covers the captures that the producer recorded up to `removed_at`.
- A producer repeats a removal until Knowledge acknowledges it, so an old one can arrive after a newer capture. The
  newer capture then stays with its revision, its analysis and its waiting delivery, and the rest of the source is
  deleted. The removal is acknowledged as applied. A newer capture with the same digest shares the revision of the
  older one, so that analysis stays too, with its tags and its place in collections.
- When the removal takes the head, the newest capture that stays becomes the head, one with a text first.
  It is analysed with the next delivery of that post.
- A capture that is covered and arrives after the removal is recorded as tombstoned and not analysed. A newer one is
  accepted and analysed like a new post.
- The instant of a capture is the one in its event id, a UUIDv7 that the producer mints when it records the fact.
  `captured_at` does not decide, because for a capture from a browser it is the clock of the browser. It serves only
  for an event id without a time. Both are compared to the millisecond, and an equal instant is covered.
- `ai_archive.subject.tombstoned.v1` deletes as [AI archive analysis](ai-archive-analysis.md) describes.
- A failure during a removal that can recover is redelivered without a limit. A repeat of an applied tombstone
  first finishes the pending blob erasure and is then acknowledged.

- A fact about a source that the user [removed from the library](library-removal.md) is acknowledged and stores no
  text. That document says for each family what brings the source back.

Tests: `crates/knowledge/tests/social_removal.rs`, `services/knowledge/tests/ingest_bus/deletion_ack.rs`.

## How long a delivery is kept

- Each claimed delivery of the social and AI archive families has a row with its event id. An hourly pass deletes a row
  8 days after it was accepted, one day more than the streams keep a message. A message that comes back later is
  ordered against the head of its source like any other, so an older one is not analysed.
- The current head of a source stays, because its analysis reads the stored snapshot. A deletion removes it. The
  row of a delivery that waits for a budget or an operator stays until the delivery ends.
- The receipt of an archive tombstone stays, because the producer repeats the tombstone until it sees the
  acknowledgement. A later tombstone of the same subject or archive keeps it too.
- The same pass deletes the [labels that wait](ai-archive-analysis.md#deletion) for a source that no repair brought back.
- The receipt of a channel recap command stays with its run. Both hold no content, and they stop a second recap.

Test: `crates/knowledge/tests/inbox_retention.rs`.

## Deletion acknowledgement

- Knowledge publishes one `knowledge.deletion.acknowledged.v1` for each deletion fact that it applied or refused.
  It names the family (`ai_archive` or `social`), the owner, the subject, the outcome and the acknowledged
  event id, and it carries no content.
- The outcome is `applied` only after the rows are deleted and the blobs are erased. While the erasure fails,
  the delivery is redelivered and nothing is acknowledged.
- A subject that Knowledge never held is `applied`, and its tombstone is recorded.
- A subject that belongs only to another tenant is `refused` with `foreign_subject`. The delivery ends at once and
  the rows of the other tenant stay.
- A repeat produces a second acknowledgement only when the first was published more than one minute before.
- A message that is undecodable, from a wrong producer or without a tenant is never acknowledged this way.

Tests: `services/knowledge/tests/ingest_bus/deletion_ack.rs`, `services/knowledge/tests/ingest_bus/tombstone.rs`.

## Failures

- A delivery that can never succeed is terminated at its first delivery, without state and with a closed class
  in the log. Examples are `undecodable`, `producer`, `unsupported`, `foreign_subject`, and `unanalysable` for a
  response that stayed invalid, a permanent provider failure or a source that the schema cannot hold.
- A failure that a later delivery can fix is negatively acknowledged with a delay of
  `min(2 s * 2^(delivered - 1), 60 s)`: 2, 4, 8, 16, 32 and then 60 seconds. It is never terminated, whatever
  the number of deliveries.
- The repository family differs for a plain transient fault, for example an unavailable README. Its fifth
  delivery publishes one retryable `knowledge.repository_analysis.failed.v1` without content and acknowledges
  the request.
- A provider refusal that an operator can fix, a used spend budget and an answer that the output bound cut off are
  waited out in every family, however long that takes. The delivery then [waits in the
  database](deferred-deliveries.md) and its message is acknowledged.

| Provider status | Class | Kind |
|---|---|---|
| 401, 403 | `auth_error` | `OperatorAction` |
| 402 | `payment_required` | `OperatorAction` |
| 404 | `model_unavailable` | `OperatorAction` |
| 400, 422, other client errors | `request_invalid` | permanent |
| 200, [cut off](real-model-providers.md#cut-off-answer) at the output bound | `output_truncated` | `OutputTruncated` |
| 200, cut off far below the output bound | `provider_truncated` | transient |

Tests: `services/knowledge/tests/ingest_bus/redelivery.rs`, `services/knowledge/tests/ingest_bus/repository_wait.rs`.

## Resuming a run

- A run of every family on this page starts from the state in the database, under a per-run lock. A redelivery after a
  transient failure or a stopped worker finishes the same run, with one accepted output and one search entry.
- A call that was in flight when a worker stopped is recorded as interrupted, and the run continues.
- A stored response is validated again without a provider call, also when the run is still at `model_requested`.
  The provider is called only to repair a stored response that is invalid.
- A run ends after 10 spent calls. A transient failure, an operator refusal, a budget refusal and a cut off answer are
  recorded and not spent, so an outage of any length never uses up a run. A failed run with 10 spent calls is not
  reopened, also when its newest call failed transiently.

Tests: `services/knowledge/tests/ingest_bus/resume.rs`, `crates/knowledge/tests/pipeline_resume.rs`.

## Outgoing facts

- Each completion or failure fact, the two channel recap facts, the deletion acknowledgement and the report of an
  operation are rows of
  `knowledge.outbox`, written in the transaction of the state change as a complete event envelope.
- The message id is derived from a natural key of the fact, such as the run or the acknowledged event. A second
  settle therefore adds no row, and a repeated publication carries the same id and is dropped by the broker.
- `platform.notification.raised.v1` is a row of the same table. The classes are `analysis_ready` and
  `budget_reached` ([Real model providers](real-model-providers.md#spend)).
- One relay publishes the rows. A row is marked published only after the broker acknowledged it, so a stop
  before that loses nothing. The relay deletes a published row after 7 days, the time for which the streams keep a
  message.
- What stops a second publication after that is the state behind the fact, not its row: the settled repository
  request, the settled recap run and the reported status of the operation. A deletion fact that repeats later gets
  its acknowledgement again, as a new row with the same message id. The two completion facts have no such state. A new
  delivery of the same source content publishes them again under the same message id. No durable of the fleet reads
  these two.
- A fact that is larger than the broker accepts is marked undeliverable, and the later facts are published. It is
  counted by `ratatoskr_knowledge_outbox_undeliverable`.

Tests: `services/knowledge/tests/ingest_bus/runtime.rs`, `crates/knowledge/tests/event_outbox.rs`.

## Connection and readiness

- The ingest consumers, the recap consumer and the relay share one connection. When the ingest and the recap are both
  enabled, their `BUS_ENDPOINT` and `BUS_CREDENTIALS_FILE` keys must be equal, and startup is refused otherwise.
- A bus that is down at startup is no error. The process tries again after 1 second, doubling to 30 seconds, and is
  not ready meanwhile. No fact is given up in that time.
- Each consumer takes one message at a time and reports progress while its handler runs, so a slow analysis causes no
  second delivery.
- `/ready` fails while an enabled consumer is not connected to its durable, while a durable differs from its
  expected settings, or while the relay cannot publish.
- A worker that ends before the shutdown is logged and started again after a delay. The process does not end.
- On `SIGINT` or `SIGTERM` each worker finishes its message within `RATATOSKR__LIMITS__SHUTDOWN_TIMEOUT_MS`.

Tests: `services/knowledge/tests/ingest_outage.rs`, `crates/knowledge/tests/config.rs`.

## Visibility

- `knowledge_ingest_redeliveries_total` on the operator listener counts every retryable negative
  acknowledgement. It has no label.
- From the second delivery on, each one is logged with `family`, `class` and `delivered`, and never with content
  or the tenant.
- No table records an abandoned delivery. The deliveries that wait for a budget or an operator have
  [their own gauges](deferred-deliveries.md#visibility).

## Size limits

- `RATATOSKR__LIMITS__BLOB_BYTES` alone bounds a stored blob. The default 16777216 holds the snapshot of the
  largest conversation that a producer can send. A larger snapshot is rejected with a size class and leaves no
  partial row.
- `RATATOSKR__LIMITS__RAW_RESPONSE_BYTES` (default 1048576) bounds only one provider response. A larger one is cut
  off before it is stored.
- The configuration is refused when `blob_bytes` is below 8388608 or below `raw_response_bytes`. The message names
  both limits.
- A search entry holds at most 300000 bytes of title, lead and body together, cut at a character boundary. Its
  `tsvector` then always stays below 1000000 bytes, near the PostgreSQL limit.

Tests: `services/knowledge/tests/ingest_bus/large_conversation.rs`.
