# Provider pipeline

How one analysis calls a provider, protects the raw response, validates it, retries or repairs, and stores
the accepted result. The rules hold for every provider; the default tests use a scripted fake.

## Provider boundary

- The pipeline calls a provider through one JSON-generation boundary. It returns the raw response bytes
  with safe request and usage facts, or a typed failure.
- Default tests use a hand-written scripted fake and make no external request. It returns its responses in
  order, and a test can inspect each generation request.

## Raw response

- A received response is checked against the size limit and stored in the content-addressed blob root of
  Knowledge before any JSON parsing. The attempt holds its `BlobRef`.
- Malformed JSON within the limit is stored too, with its validation outcome, before the run fails or
  repairs.
- Raw bytes, paths and response text never enter a log or an event.

## Validation

- The raw JSON is validated against the schema that is generated from the typed result, before it is
  deserialized. The checks of citations and uniqueness follow.
- An invalid value is never coerced. Output that passes the schema but cites a block that is absent from
  the source is rejected.

## Retry and repair

- One delivery makes at most two provider calls. The second call is either a retry after a transient failure
  or a repair after an invalid response, never both.
- A permanent provider failure, a response over the size limit and a second invalid response end the run
  without another call. Both outcomes stay recorded.
- A run spends at most 10 calls over all deliveries. A call that failed transiently, a spend budget refusal
  and a refusal that an operator can fix are recorded and are not spent.
- A call without a recorded outcome is abandoned: the process stopped during it. A run with two abandoned
  calls is failed instead of called a third time.
- A run that already holds a raw response validates that response again before it calls the provider.

## Acceptance

- The accepted output and the change to `persisted` commit in one transaction. A run completes only after
  that commit.
- The same request again returns the stored result, and the provider is not called.
