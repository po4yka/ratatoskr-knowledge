# Analysis runs

The immutable source references of Knowledge, and the durable state and attempt history of one analysis.
Every analysis family uses the same run, except the
[channel recap](channel-digest-recap-analysis.md), which has its own run and limits.

## Source references

- A source reference holds the tenant, the bounded context that owns the source, the source document
  identifier, the content digest, and the `BlobRef` of the source provenance.
- A changed digest creates a new source revision. The earlier revision stays addressable and is never
  overwritten, and the two are different inputs for an analysis.
- A collection item or a highlight keeps the analysis and the source revision that it was made for, also
  after a later revision is registered.

## Run identity

- A run is unique by tenant, source revision, analysis contract, prompt version, context builder version
  and model policy.
- The same request again returns the existing run. It creates no attempt and no second result.

## States

A run moves only through these states. `failed` is always an explicit state.

| State | Meaning |
|---|---|
| `queued`, `context_prepared` | No provider call was made yet. |
| `model_requested` | A call is in flight, or the run is between two calls. |
| `response_received` | The raw response is stored and not yet judged. |
| `schema_validated` | The response is valid. |
| `repaired` | A repair call is due after an invalid response. |
| `persisted` | The accepted output is stored. |
| `indexed` | The [embeddings](embedding-search.md) of the output are stored. |
| `completed`, `failed` | The run ended. |

- A run at `persisted`, `indexed` or `completed` never moves back. A replay returns its stored output and
  creates no attempt and no result.
- A `failed` run is reopened to `queued` only when its newest attempt is a `transient_failure`: a transient
  provider fault, a spend budget refusal, or a refusal that an operator can fix. Any other failed run
  stays failed.
- One executor holds a run at a time, through a per-run advisory lock. Another executor gets a conflict
  and changes nothing.

## Attempts

- Each provider call has one attempt row. Ordinals are unique in a run and increase.
- A row holds the reason (`initial`, `retry` or `repair`), the provider, the model, the model policy, the
  provider request identifier when known, the raw response reference when received, the token usage, the
  duration and a safe outcome with its error class or validation code.
- A repair after an invalid response leaves two ordered rows. Both keep their outcome and their raw
  response reference.
- An answer with U+0000 in a string is invalid (`nul_character`) and gets its one repair, because PostgreSQL
  cannot store that character. A channel recap records the same answer as `schema`.
