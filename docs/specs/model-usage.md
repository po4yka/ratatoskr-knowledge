# Model usage

What the paid models cost, how much of each spend limit is used, and what waits. The rules of the limits are in
[real model providers](real-model-providers.md#spend).

## Whose numbers

- The usage ledger names no tenant and no source, so every number is of the whole installation.
- `GET /internal/model-usage` is on the API listener, which is loopback only, like the other `/internal/` routes. It
  takes no tenant and refuses one. The caller must show it only to the owner of the installation: Knowledge does not
  know who that is.

## Request

| Parameter | Rule |
|---|---|
| `days` | Optional, 1 to 92, default 31. The number of UTC days in `days`, the current one included |

| Status | `error` | When |
|---|---|---|
| 400 | `invalid_parameters` | `days` is out of range, or another parameter is there |
| 503 | `model_usage_unavailable` | the database failed |

Every response has `Cache-Control: no-store`.

## Answer

| Field | Content |
|---|---|
| `read_at` | the instant of the numbers. One snapshot of the database gives all of them |
| `limits` | one entry for each limit that a paid provider can use now |
| `from`, `to` | the first and the last UTC day of `days`, as `YYYY-MM-DD` |
| `recorded_since` | the UTC day of the oldest call in the ledger, or null when no call was ever recorded |
| `days` | the calls by `date`, `purpose`, `provider` and `model`, in this order |

- An entry of `limits` has `limit`, `purposes`, `provider`, `model`, `waiting`, `day` and `month`.

| `limit` | `purposes` of the ledger | There when |
|---|---|---|
| `new_work` | `inference`, `question` | the ingest or the channel recap uses OpenRouter, or [questions](library-questions.md) are enabled |
| `archive_work` | `archive` | the ingest uses OpenRouter |
| `embeddings` | `embeddings` | an embeddings provider is configured |

- `day` and `month` are the current UTC windows. Each has `ends_at`, `used_tokens`, `allowed_tokens`,
  `used_cost_micro_usd` and `allowed_cost_micro_usd`. The first ceiling that is reached refuses the next call.
- The use counts the calls of the configured provider only, as the ceilings do. After a change of the provider, `days`
  can therefore show more than the limit does.
- A call is refused when its projection does not fit. So work can wait while a little of the limit is left.
- A question never waits, so `waiting` does not count one.
- `waiting` of the two analysis limits is the number of [deliveries that wait](deferred-deliveries.md) for a spend
  limit. It includes a delivery whose one call is larger than a whole ceiling. It leaves out one that waits for an
  operator or for another output bound.
- `waiting` of `embeddings` is the number of analyses without vectors that the
  [indexer](embedding-search.md#background-indexing) still tries, for whatever reason: a used limit, a fault of the
  provider or only the next pass. The database does not keep the reason. Search finds them by text.
- An entry of `days` has `calls`, `input_tokens`, `output_tokens` and `cost_micro_usd`. Work with vectors has no output
  tokens.

## Nothing is not free

- Without a paid provider `limits` is empty. A fixture or a scripted provider writes no ledger row and has no limit.
- A day without a paid call has no entry in `days`. `days` can have entries while `limits` is empty, from the time when a
  provider was configured.

## What the cost is

- Money is an integer in micro US dollars: 1000000 is one dollar.
- Each cost is an estimate: the counted tokens times the price that was configured at the time of the call. A later
  change of a price changes no recorded cost. It is not the bill of the provider.
- The estimate leaves out:
  - a cache write above the input price, a higher price for a long prompt or for a time of day, and a fee for each
    request;
  - a fee of OpenRouter itself, such as the one for buying credit;
  - a call that failed with an error status or before an answer began, which is taken as not billed;
  - the live checks that an operator runs by hand, which do not use the ledger.
- The estimate can be too high for a call that runs now, that was cancelled or that failed without telling its tokens:
  it holds the projection. It is also too high when a provider charges less than the configured price, which is the
  most that it may charge.

## Ledger

Nothing removes an old row of the ledger, and a [deletion](privacy-deletion.md#what-stays) does not either, so the days of
a report are complete since `recorded_since`.

Tests: `services/knowledge/tests/model_usage.rs`.
