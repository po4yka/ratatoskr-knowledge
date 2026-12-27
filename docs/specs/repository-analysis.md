# Repository analysis

How Knowledge accepts a repository analysis request, analyses the repository metadata and README, and
answers with exactly one terminal fact. The Catalog and GitHub services see the request and the answer.

## Request

- A request is stored as one pending record under its published idempotency digest.
- An exact redelivery is acknowledged as a duplicate and adds no record.
- A digest that is reused for different immutable data is refused, and the first record stays as it is.

## Evidence

- The context is built only from the typed metadata of the request and its README revision, and the same
  input gives the same context.
- A present README is read only through its immutable `BlobRef`. It must belong to `ratatoskr-github`, be
  `text/markdown`, and match the length and the SHA-256 digest of the reference. An absent README is an
  explicit state of the request.
- The source belongs to the owner context `ratatoskr-github`, with a README and without one, so one
  [deletion](privacy-deletion.md) of the repository removes every revision. Without a README, Knowledge stores the
  request itself as the snapshot of the source, and the deletion erases that blob too.
- Knowledge never queries a Catalog table and never fetches a README URL.

## Result

- `summary` has 1–2000 characters, `topics` at most 12 items, and `evidence_excerpt` 1–500 characters. An
  unknown field is refused.
- `evidence_excerpt` must be an exact part of the README or of the metadata, and `readme_evidence`
  (`present` or `absent`) must match the request.
- Output that breaks the schema or cites absent evidence is recorded as an invalid attempt. No analysis is
  stored for it.
- An accepted analysis is stored with its source provenance and creates a search entry with a stable source
  and revision identity, which only the owning tenant sees.
- Search shows a repository once. One tenant and one repository id are one source, with a README and without one. The
  shown revision is the one of the newest request that has an accepted analysis. A newer request that failed or still
  waits takes nothing away.
- The newest request is the one with the latest time in its request id, which the Catalog creates together with the
  revision and can send later. A request id without a time counts from its first admission. A redelivery or a late
  end of an older request therefore never makes it the shown one.

## Spend

A repository call is checked against the limit of new work in the [budget ledger](real-model-providers.md#spend) before
it is made. When earlier new work of any family used the limit, the provider is not called and the request stays pending
and [waits in the database](deferred-deliveries.md).

## Terminal fact

- A request for a repository that the user [removed from the library](library-removal.md) is not recorded. It gets
  the failed fact with `not_authorized` and `retryable` false.
- A terminal fact is created only when the request matches the pending record exactly: the request, the
  owner, the repository and the source revision. With another source revision the record stays pending and
  no fact is created.
- `knowledge.repository_analysis.completed.v1` carries the result reference `analysis:<run id>`.
  `knowledge.repository_analysis.failed.v1` carries a safe failure code and whether a retry can help, and
  no result reference.
- The record keeps the result reference or the failure code. The state change and the outgoing fact commit
  together, and a second attempt to finish a terminal record creates no fact.
