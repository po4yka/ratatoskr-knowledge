# Privacy deletion

How Knowledge erases everything that it derived for a tenant, a source or an archive, and what stays.

## Scopes

| Scope | Selected by | Removes |
|---|---|---|
| Tenant | tenant | every row of the tenant |
| Source | tenant, owner context, source document identifier | every revision of that source and its derived rows |
| Archive | tenant, archive identifier | every source of that archive and its derived rows |

- One transaction removes `source_refs`, `analysis_runs`, `analysis_attempts`, `analysis_outputs`,
  `search_projection_inputs`, `search_documents`, `embedding_chunks` and `embedding_failures`.
- The document of an analysis is a column of `analysis_outputs`, so it goes with that row. This also holds for a
  source whose bytes another service owns, such as a note, a README or an extracted document.
- It also removes the [user content](user-content.md) and the inbox state: inbox snapshots, heads, archive
  object payloads, repository requests, tombstones, note guards, capture operations, budget notices,
  [deliveries that wait](deferred-deliveries.md) and outbox rows. A source or archive scope removes only
  the matching rows, and keeps sibling rows and the receipt that makes its own tombstone idempotent.
- After the deletion of an archive, the fact that repairs a conversation or project runs a source deletion that keeps
  the new head, its delivery and an analysis of the same text and title. The first other new revision after the
  deletion runs one that also keeps the previous head. Each has its own audit row
  ([AI archive analysis](ai-archive-analysis.md#deletion)).
- The tags, the favorite and the collection places of a source whose analyses an archive deletion removed wait without
  any text for its next analysis, for 8 days when the source has no current fact
  ([AI archive analysis](ai-archive-analysis.md#deletion)). A source or tenant deletion removes them, and the audit row
  counts these sources. The audit row of the archive does not count what waits.
- Known gap: a conversation or project that gets no new revision after the deletion keeps its superseded revisions,
  which search does not show and which can hold deleted text. A revision with the messages of a kept previous head
  and another title stays too.
- A source or archive scope withdraws the [questions](library-questions.md#retention-and-deletion) whose model got a
  passage of a removed source: their statements, passages and raw responses go, and the text of the question stays. A
  tenant scope removes the questions. The audit row counts both as `questions_deleted`.
- The [removal of an item from the library](library-removal.md) is a source deletion that also keeps later facts out.
  Only a tenant deletion removes the rows of `removed_sources`.
- Tags, collections, capture operations, budget notices and the [channel recap](channel-digest-recap-analysis.md) state go only with a tenant. The
  rows of all five recap tables are counted together as `channel_recap_rows`. The outbox rows of the recap facts
  are counted with the other outbox rows.
- Other tenants and sibling sources never change.

## Audit and verification

- Each deletion writes one `deletion_records` row in the same transaction, with the scope, the identifiers, the
  count for each table, the number of removed blobs and the completion time. Another connection sees either all
  rows and no audit, or no rows and the audit.
- The job then checks that no row of the scope is left, the inbox and recap rows included. A surviving row
  fails the deletion.
- A deletion can run again. The receipt and the audit then show zero rows.

## Blobs

- The deletion queues only the Knowledge-owned digests of the rows that it deletes, in the same transaction. It
  never lists the blob root.
- After the commit a queued blob is removed only when no attempt, output, recap attempt or source still
  references it. A blob that another tenant shares stays readable.
- Blobs that another service owns are never removed. The receipt lists their digests.
- A raw response whose run was deleted during the call is queued too, and so is a snapshot whose source was refused.
- A later deletion also collects what an interrupted one left in the queue, and reports it apart from its own
  removals.
- Registering a reference and erasing a blob take the same per-digest lock. A registrar that finds the blob
  gone stores it again from the bytes it holds, so no committed row references a missing blob.

## What stays

`provider_usage` is never changed. It is the evidence for the spend limits and names no tenant and no source.
