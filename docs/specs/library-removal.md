# Removal from the library

How Knowledge removes one item at the request of its user, how it keeps the item out, and how the item comes
back. Edge owns the button, the confirmation and the operation. The deletion itself follows
[privacy deletion](privacy-deletion.md) with a source scope.

## Identity

An item is a tenant, a family and the identity that the owner service gives the source.

| Family | `source_id` |
|---|---|
| `article` | the document of the Extractor |
| `repository` | the repository of the Catalog |
| `social` | the social source |
| `ai_archive_conversation` | the conversation |
| `ai_archive_project` | the project |
| `note` | the file |

## Routes

Both are on the API listener and take a JSON body. An unknown field is refused.

| Route | Body | Answer |
|---|---|---|
| `POST /internal/library/removals` | `tenant`, `family`, `source_id`, `requested_at` | 200 `{"state": "removed"}` or `{"state": "kept"}` |
| `POST /internal/library/returns` | `tenant`, `family`, `source_id` | 200 `{"state": "returned"}` |

| Status | `error` | When |
|---|---|---|
| 400 | `invalid_request` | the body does not have this form |
| 400 | `invalid_tenant` | the tenant of a removal is not a tenant reference |
| 400 | `invalid_requested_at` | the time is more than 60 seconds in the future |
| 400 | `invalid_family` | a return names an article |
| 404 | `source_not_removed` | a return names a source that the tenant never removed |
| 503 | `library_unavailable` | a row or a blob could not be deleted, or the database failed |

## Removal

- It deletes every revision, analysis, label, highlight, search entry, waiting delivery and stored delivery of the
  source, and withdraws the answers that used it. Rows of another tenant or source stay.
- The answer comes after the rows and the Knowledge-owned blobs are gone. After a 503 the same request finishes the work.
- `requested_at` is when the user asked, and orders the removal. A request that is not later than the last one that
  was applied deletes nothing more and answers `removed`. So a repeated request does not take what came after it.
- `kept` says that the source is not removed here, and that everything that Knowledge has of it was stored after
  `requested_at`. This happens when a restored database gets an old request again. Nothing changes.
- A source that Knowledge does not have is removed too: its first fact can still be on the way.
- An open [repeat](library-reanalysis.md) ends as failed with `knowledge.reanalysis.source_removed` in the same
  transaction. Its call to the model can still run, and its answer is not kept.
- A pending [repository request](repository-analysis.md) gets its failed fact in the same transaction, with
  `not_authorized` and not retryable.

## What stays out

`removed_sources` has one row for each removed source: its identity, the time of the removal and the time of the
return. It has no text, title or address, and only a tenant deletion removes it. While the source is out, no text
of a refused fact is stored and no model is called.

| Family | What brings the source back |
|---|---|
| `article` | a document fact that was made after the removal: the Extractor makes one when the page is sent again |
| `social` | a fact that names an operation and was made after the removal: the user sent the link |
| the others | only a return |

- The time of a fact is the time in its event id, or its own time when the id has none.
- A synchronization, an import or a changed file brings nothing back, also with a new text.
- An operation that waits for a refused document or post ends with the warning
  `knowledge.analysis.source_removed`.
- A repository request for a removed repository gets one failed fact, with `not_authorized` and not retryable.
- A return only opens the way. The item appears with the next fact of its owner service.
- `GET /internal/analyses/by-source` answers 404 `source_removed` while a source is out
  ([analysis read](analysis-read.md)).

## Races

- A removal and every way in take the same lock of the source. A fact is stored before the removal, which then deletes
  it, or it finds the source removed.
- A call to the model that runs during the removal is not interrupted. Its answer is not kept: no row names it, and its
  blob is erased. The operation ends with `knowledge.analysis.source_removed`.

Tests: `crates/knowledge/tests/library_removal.rs`, `services/knowledge/tests/analysis_read/removal.rs`,
`services/knowledge/tests/ingest_bus/repository.rs`.
