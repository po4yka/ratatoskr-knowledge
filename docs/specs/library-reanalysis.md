# Repeat of an analysis

How a user has an item of the library analysed again. Edge owns the button and the operation. Knowledge makes the new
analysis from the text that it has, so no owner service states the source again, and none gets a fact about it.

## Route

`POST /internal/library/reanalyses` on the API listener takes `tenant`, `analysis_id` and `operation_id`. An unknown
field is refused.

| Status | Body | When |
|---|---|---|
| 202 | `{"operation_id": "<uuid>"}` | the repeat is stored |
| 400 | `{"error": "invalid_request"}` | the body does not have this form |
| 404 | `{"error": "analysis_not_found"}` | the tenant has no such accepted analysis |
| 503 | `{"error": "library_unavailable"}` | the database failed, or this process makes no analyses (`ingest` is off) |

- `operation_id` of the answer is the operation that ends with the new analysis. When a repeat of the source is open
  already, it is that one, and the caller joins it: one source has one open repeat, so two clicks are one paid call.
- The same `operation_id` again starts nothing, also after its end and after the deletion of the item.
- The text is the one that search shows for the source, also when `analysis_id` is an older analysis.

## What is made again

The repeat is a new [run](analysis-runs.md#run-identity) with the next repeat number and the prompt, the contract and the
model of today. It uses the normal limits, and the spend limit for work that a user asks for.

| Family | Input |
|---|---|
| `article` | the stored document |
| `note` | the stored text and title |
| `repository` | the stored README, and the attributes of the request that named this revision |
| `social`, `ai_archive_conversation`, `ai_archive_project` | the snapshot that Knowledge keeps as a blob |

- The analysis that is there stays, and search shows it, until the new one is accepted.
- The new one then takes the [tags, the favorite, the places in collections, the read state and the
  highlights](user-content.md#a-newer-analysis-of-the-same-source). The old one stays readable and names the
  [newer one](analysis-read.md#analysis).
- A later delivery of the same text finds the newest accepted analysis. It never brings an older one back and is no
  further call.

## The end of the operation

The operation gets one `platform.operation.reported.v1`, like a [capture](knowledge-ingest.md#the-operation-of-a-capture).

| What happened | Status | Result or error |
|---|---|---|
| The new analysis is accepted | `succeeded` | `knowledge.analysis`, `analysis:<uuid>` |
| It was cancelled | `cancelled` | none |
| It will not come | `failed` | one error of the next table |

| Error | Retryable | Cause |
|---|---|---|
| `knowledge.reanalysis.limit_reached` | yes | a spend limit refused the call |
| `knowledge.reanalysis.provider_unavailable` | yes | only an operator can fix the refusal, or no try succeeded for one hour |
| `knowledge.reanalysis.answer_invalid` | yes | the answer was invalid after its repair, too large or cut off |
| `knowledge.reanalysis.provider_refused` | no | the provider refused the item for good |
| `knowledge.reanalysis.source_removed` | no | the item was [removed](library-removal.md) meanwhile |
| `knowledge.reanalysis.failed` | no | any other cause, for example a stored input that cannot be read |

- A repeat never waits for a spend limit or an operator. It ends at once, and the user can ask again.
- A failure that can pass is tried again after the age of the repeat, at least 15 seconds and at most 10 minutes. The
  first failure after one hour ends it.
- One worker makes the repeats one after the other, and looks every 5 seconds. The repeats are in
  `knowledge.reanalysis_requests`, so a restart loses none.
- A cancel of a repeat that waits is confirmed at once and makes no call. A call in flight is not aborted.

Tests: `crates/knowledge/tests/reanalysis/`, `services/knowledge/tests/analysis_read/reanalysis.rs`,
`services/knowledge/tests/ingest_bus/capture_operation.rs`.
