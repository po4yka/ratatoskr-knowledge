# Embedding search

How accepted analyses become versioned vectors, and how one search combines the text ranking and the vector
ranking for a tenant. [Search documents](search-documents.md) describes the text side and the endpoint.

## Chunks

- Chunks are cut from the title, lead and body of the search entry. The policy has an immutable version,
  `article-chunks.v1`, a target size (default 1600 characters) and an overlap (default 200 characters, always
  below the target).
- The same text under the same policy always gives the same chunks with the same ordinals.
- A window of text is at most the target size. The stored chunk is the title, the overlap from the previous
  window, and the window. A larger target gives fewer or equally many chunks.

## Vector identity

- Each vector row holds the source revision, the tenant, the accepted output, the ordinal, the digest of the
  chunk text, the chunking version, the provider, the model, the dimensions and the embedding prompt version.
  A row is never written without them.
- Vectors are stored in the PostgreSQL schema of Knowledge in a column of 1536 dimensions, with an index for
  cosine distance. The configured dimensions must be the same.
- A vector with another number of dimensions fails validation. It is never converted, and no partial row is
  stored.
- Applying the schema a second time succeeds and changes nothing.

## Background indexing

- A background step selects runs at `persisted`, embeds them under the active identity, and stores the
  vectors together with the change to `indexed` in one transaction. A further pass changes nothing.
- The step reads only durable state. After a restart the runs that are still `persisted` are selected again,
  and no vector row is duplicated.
- Batch size, request deadline, request spacing, input size and the spend limits are checked before a
  provider call. The step stops within the drain time of the process and loses no recorded result.

## Indexing failures

- A failed call or a failed validation leaves the accepted analysis untouched and the run at `persisted`. One
  failure entry per source and identity holds the error class and the attempt count.
- After the configured number of failures (default 5) the step makes no more calls for that source. Only a
  [reindex](reindex-jobs.md) that succeeds clears the entry.
- When the spend ledger is exhausted, no request is sent and the refusal is recorded as a failure entry.

## Hybrid ranking

- A query with text runs hybrid when an embeddings provider is configured. One leg ranks by the weighted text
  score, the other by cosine similarity.
- A query binds exactly one identity of provider, model, prompt version and chunking version. Vectors of any
  other identity are invisible until a reindex.
- Both legs apply the same tenant scope and read-state filter.
- The legs are fused with Reciprocal Rank Fusion with the constant k=60. Ties go to the most recently updated
  document, then to the document identity. Each leg supplies at most 200 candidates.
- The same query with the same page against unchanged data gives the same results, order and snippets.

## Without embeddings

- When no embeddings provider is configured, search is the text path only: recent documents for a blank query
  and text ranking otherwise. No provider error reaches the caller.
- When the query embedding fails or has a wrong shape, that query gets the text ranking.

## Model changes

- Startup, analysis and search never rewrite stored vectors, also when the configured identity changed. Only
  the explicit [reindex job](reindex-jobs.md) does.
