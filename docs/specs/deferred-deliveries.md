# Deferred deliveries

What happens to an ingest delivery whose analysis is refused by a spend budget or by a provider that an operator has to
fix, or whose answer the output bound cut off. [Knowledge ingest](knowledge-ingest.md) describes every other delivery.

## Where it waits

- The stream drops a message after 7 days, and a message that waits holds up its durable. So the delivery waits in
  `knowledge.deferred_deliveries`: the envelope is stored, and the message is acknowledged after that commit.
- The wait for a budget, an operator or another output bound has no limit in time.
- A crash between the commit and the acknowledgement brings the message back. There is still one row, and the time
  since which it waits stays.
- One worker gives the stored envelope to the handler of its family, so the facts, the reports, the notifications and
  the checks are those of a delivery from the bus. The row is deleted after the handler finished. A crash before that
  repeats the handler, which makes no second provider call for an accepted analysis and publishes no second fact.
- One handler of a family runs at a time, from the bus or from the table.
- A transient failure of a delivery from the bus stays on the bus.
- [Channel recaps](channel-digest-recap-analysis.md) do not wait. `ratatoskr-channel-digests` fails a run that waits
  longer than its deadline (30 minutes by default, one day at most) and ignores a recap that comes later. A recap that
  waits for the next window would be paid for and not read, so the run fails at once and the user can ask again.

## When it is tried again

| Refused by | Next attempt |
|---|---|
| a spend budget | the start of the next UTC day, also when the monthly ceiling refused |
| a whole ceiling that is smaller than the one call | the start of the next UTC day, or of the process |
| the provider, for an operator | after 5 minutes, doubling up to 1 hour |
| the output bound, which [cut the answer off](real-model-providers.md#cut-off-answer) | the start of the next UTC day, or of the process |

- The refusal of one delivery moves all that wait for the same reason, because they share the provider and its
  ceilings. So one delivery asks for all. New work and [archive work](real-model-providers.md#archive-work) have
  separate limits, so a budget refusal moves only the deliveries of the same work: neither waits for the limit of the
  other. An operator refusal moves both. A day on which the monthly ceiling still refuses costs one query and no
  provider call.
- A delivery whose one call is [larger than a whole ceiling](real-model-providers.md#spend) moves only itself, because
  a smaller one can still fit. Its reason in the table is `budget`. It ends its wait when the process starts with a
  higher ceiling.
- A cut off answer moves only its own delivery, because another text can need less output. Its reason in the table is
  `output_truncated`. The settings are read at the start of the process, so the retry of the next day is only for an
  answer that comes out shorter. It is one paid call a day for each such delivery.
- When a delivery that waited for the operator ends, the others that wait for the operator are due at once.
- At the start of the process all of them are due, because the operator can have raised a ceiling or the output bound,
  or changed a credential. The first refusal moves them away again.
- A delivery that fails for another reason after its wait, such as note bytes that are gone or a README route that
  does not answer, is tried again alone, after 5 minutes and doubling up to 1 hour. After 7 days of such failures the
  next one ends it: a repository request gets its `failed` fact, and every other family gets a line in the log. The
  time that a delivery waited for a budget or an operator is not counted.

## Order

- The tenants take turns, one delivery each.
- Inside a tenant new work comes before archive work, so an import does not hold back a link.
- In each of the two a document or post whose capture handed its operation over comes first, then the other documents,
  notes, repositories, archive objects and social posts. In each group the one that waits longest comes first.
- A delivery that was tried from the table three times without an end goes behind all others, so that one which can
  never succeed does not stop the rest.

## What the user sees while it waits

| Family | State |
|---|---|
| Captured document, or a post with an operation | Its operation ended as `partially_succeeded` with the warning `knowledge.analysis.deferred`. A new source is not in the search. The user gets `analysis_ready` when the analysis is there |
| Note | The search shows the last analysed revision, or nothing for a new note |
| Repository | The request is pending at the requester. The search shows the last analysed revision |
| Archive object, other social post | The search shows the last analysed revision, or nothing for a new source |

A used budget also raises one `budget_reached` notification for each owner, limit and window ([Real model
providers](real-model-providers.md#spend)).

## What ends it early

- A newer revision of the same note, archive object or social source removes the older one at once, with its snapshot
  in the inbox. A post whose capture handed its operation over is not removed, and does not remove another one: each
  such delivery ends its own operation. They make one call together, because all of them analyse the current revision.
- A newer request for the same repository removes the older one. The older request gets a `failed` fact with
  `dependency_unavailable`, retryable, in the same transaction, because the requester keeps it open until a fact
  comes.
- A cancel of the capture ends its waiting analysis without a provider call. The operation is reported already, so
  there is no second report and no notification.
- Each [deletion](privacy-deletion.md) scope removes the matching rows, and so does the removal of a source, a note or
  a vault connection. The check after a deletion counts them.

## Visibility

- `ratatoskr_knowledge_deferred_deliveries` is the number of deliveries that wait, and
  `ratatoskr_knowledge_deferred_oldest_seconds` is how long the oldest one does. Both are gauges without a label. They
  are absent until the first read, and when the ingest is not enabled.
- The log names the family and a closed class. An envelope can hold the full text of a source, so nothing of it is in
  the log or in a metric.

Tests: `crates/knowledge/tests/deferred.rs`, `services/knowledge/tests/ingest_bus/waiting.rs`,
`services/knowledge/tests/ingest_bus/social_operation.rs`, `services/knowledge/tests/ingest_bus/archive_budget.rs`.
