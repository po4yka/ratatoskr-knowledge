# Embedding search

How accepted analyses become versioned vectors, and how one search combines the text ranking and the vector
ranking for a tenant. [Search documents](search-documents.md) describes the text side and the endpoint.

## Chunks

- Chunks are cut from the title, lead and body of the search entry. The policy has an immutable version,
  `article-chunks.v1`, a target size (default 1600 characters) and an overlap (default 200 characters, always
  below the target).
- The lead comes first when the body does not begin with it, as in an article, whose first paragraph is only there.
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

## Providers

- One embeddings provider is active, named by `RATATOSKR__PROVIDER__EMBEDDINGS__PROVIDER`. The name is required
  with an API key and is the provider in the identity of every vector.

| Name | Request | Credential header | Default base URL |
|---|---|---|---|
| `openai` | `POST {base}/embeddings` | `Authorization: Bearer` | `https://api.openai.com/v1` |
| `openrouter` | `POST {base}/embeddings` | `Authorization: Bearer` | `https://openrouter.ai/api/v1` |
| `gemini` | `POST {base}/models/{model}:embedContent` | `x-goog-api-key` | `https://generativelanguage.googleapis.com/v1beta` |

- Every request names the dimensions (`dimensions`, or `output_dimensionality` for Gemini), so the model must
  support 1536: for example `text-embedding-3-small`, `text-embedding-3-large`, `gemini-embedding-2` or
  `gemini-embedding-001`. `text-embedding-ada-002` does not accept the field.
- `openai` and `openrouter` take at most 16 texts in one request. `gemini` takes one, because
  `gemini-embedding-2` gives one aggregated vector for several texts of a request. Rate, budget and usage are
  accounted for each request, so a long source costs one request slot for each Gemini chunk.
- A Gemini vector is scaled to length 1 before it is stored or compared. `gemini-embedding-001` does not do that
  for 1536 dimensions. A vector of zeros is refused.
- Embeddings have their own four ceilings. Usage is counted for each purpose, so the analysis limits and embeddings do
  not spend each other's budget when one provider serves both. A refusal during indexing raises a `budget_reached`
  notification ([Spend](real-model-providers.md#spend)); a refused search query raises none.
- An API key needs the input price of the model, as for [inference](real-model-providers.md#configuration).
- With `openrouter` that price is also the most that a provider may charge: each request carries it as
  `provider.max_price.prompt`. When no provider is that cheap, the answer 404 is `model_unavailable`. It ends the
  indexing pass and spends no attempt of the source, a search query gets the text ranking, and the log has the warning
  of the [price limit](real-model-providers.md#price-limit). `openai` and `gemini` have one price and get no limit.
- An answer without token usage is charged by the estimate that admitted the request: one token for four
  characters.
- An answer with another number, order or dimension of vectors than the request is `request_invalid`.
- The texts carry no task prefix and no task type, for documents and for queries alike.
- The Gemini model id has no `models/` prefix and only letters, digits, `-`, `.` and `_`, because it is a part of
  the request path.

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
- A run that cannot be indexed never holds back another run. Runs without a search entry of their own output and
  sources at the failure limit are not selected, and sources with fewer failures come first.
- A failure that every request would meet adds no failure entry: an exhausted budget, a rate limit, a refused
  credential or payment, an unknown model or a network fault. It ends the pass, and the next pass waits for the
  poll interval. A server fault adds an entry and ends the pass as well.
- When the spend ledger is exhausted, no request is sent.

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
- After a change of the provider, the model or the prompt version, the stored vectors are not compared with a
  query. Those sources are found by text until `reindex-embeddings` has replaced their vectors. New analyses get
  vectors of the new identity without a reindex.
- When such vectors exist, startup writes one warning with the number of sources and the name of the job.
