# Reindex jobs

The two operator jobs that rebuild search entries and vectors from the stored state of Knowledge.

| Command | Rebuilds | From |
|---|---|---|
| `reindex-search-documents` | `search_documents` | the stored title, lead, body, document and output of each entry |
| `reindex-embeddings` | vectors | the search entries, under the configured identity |

## Scope and order

- Both jobs take no scope, `--tenant <tenant>`, or `--tenant <tenant> --source-doc <owner_context>:<document_id>`.
  Rows outside the scope are never selected and never changed, also when they are stale.
- A job processes one source at a time in ascending source identifier order. There are no parallel provider
  calls.
- Each source commits on its own. A stopped job keeps its finished sources, and the next run selects only the
  rest. A run with nothing left to do writes nothing and calls no provider.

## Search entries

The rebuild restores a missing or damaged row to the stored text and never fetches a source again. A source
without stored input is counted as skipped.

## Vectors

- Provider, model, chunking version and prompt version come only from the validated configuration. No scope
  changes them.
- The old vectors of a source are deleted only in the transaction that stores their replacements. Analyses and
  outputs stay byte-identical.
- After a change of the embeddings provider or model, `reindex-embeddings` without a scope is the full reindex.
  Text search works during the job, and each source returns to vector search when it commits.
- The job fails before it opens the database when there is no usable embeddings configuration.

## Output

- A job prints one progress line for each committed source and one final line with the processed and the
  failed total.
- It exits with zero on full success. When a source fails, earlier commits stay and the exit code is not zero.
