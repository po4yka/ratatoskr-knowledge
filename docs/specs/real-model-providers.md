# Real model provider

How Knowledge calls its one real inference provider, OpenRouter, how it bounds time and spend, and what never
leaves the process. [Provider pipeline](fake-provider-pipeline.md) describes what happens with the answer.

## Wire format

- There is exactly one real inference adapter. The [embeddings providers](embedding-search.md#providers) are
  separate. It speaks the OpenRouter chat completions protocol behind the
  provider-neutral boundary.
- The fixed policy is the system message. The task, the output schema and the untrusted source content are in the
  user message. The body carries the model id, a JSON-only response format, the output token bound and the
  [price limit](#price-limit), and never a credential.
- The response format is `json_schema` with `strict: true` and the output schema of the family. A provider that
  supports it writes nothing else. A provider can ignore it, so the prompt still has the schema, and each answer is
  validated and can be repaired.
- Each object of a schema is closed and each of its properties is required, as strict mode wants. The request leaves
  out what strict mode does not document: `$schema`, `format` with a Rust integer name, a description beside a `$ref`,
  and a `oneOf` of constants, which becomes the same `enum`. It accepts the same values, and the contract does not
  change.
- With a configured reasoning effort the body also carries `reasoning` with that `effort` and `exclude: true`, for
  every family and the channel recap. The answer then has no reasoning text. Without the setting the model decides, and
  most current models reason.
- A success gives the content bytes, which are still untrusted, the input and output tokens and the provider
  request identity.
- Contract tests check the mapping with recorded fixtures and make no live request.

| Answer | Class | Kind |
|---|---|---|
| Rate limit | `rate_limited` | transient |
| Server fault | `server_error` | transient |
| Network fault | `network` | transient |
| Deadline, 408 | `timeout` | transient |
| 401, 403 | `auth_error` | waits for the operator |
| 402 | `payment_required` | waits for the operator |
| 404 | `model_unavailable` | waits for the operator |
| Other client error | `request_invalid` | permanent |
| Body above the cap | `size_limit` | permanent |
| 200 with `finish_reason` `length` at 90 % of the output bound or more | `output_truncated` | waits for another setting |
| 200 with `finish_reason` `length` below 90 % of the output bound | `provider_truncated` | transient |

Each classified answer keeps its HTTP status.

### Cut off answer

- The reasoning tokens use the output token bound too. A model that spends all of it on reasoning gives a successful,
  billed answer with no content and the `finish_reason` `length`.
- Every answer with that reason is a cut off one, whatever its content is: missing, empty, cut or complete.
- Below 90 % of the bound the provider stopped by itself, and no setting is at fault. That is `provider_truncated`. The
  delivery makes its second call at once, which can go to another provider, and is redelivered like after another
  transient failure. The margin of 10 % is there because the provider and the model can count tokens differently.
- At 90 % of the bound or more, or without a token count, the bound is the cause. That is `output_truncated`, and the
  next rules are for it only.
- It is not repaired and not repeated in the same delivery, because the same bound would cut it again. The delivery
  [waits alone](deferred-deliveries.md#when-it-is-tried-again), so a long text holds nothing else back. A channel recap
  fails at once as unavailable.
- One warning in the log for each such answer names the model, the output bound, the reasoning effort, the counted
  tokens and the two settings that can fix it: `RATATOSKR__LIMITS__PROVIDER_MAX_OUTPUT_TOKENS` and
  `RATATOSKR__PROVIDER__OPENROUTER__REASONING_EFFORT`. It never holds the text.

## Transport limits

- Each call has a deadline (default 180000 ms), and all tries of the call share it. A stalled server gives a transient
  `timeout`. A delivery makes at most two calls, so it ends within 6 minutes by default. The ack wait of the bus does
  not limit it, because the worker reports progress while the call runs.
- The output token bound is 8192 by default. It holds the reasoning and the answer. The model has to write about 47
  tokens a second to reach the bound within the deadline. A slower one gives `timeout` and not `output_truncated`.
- A request to another service of the fleet (README, digest manifest) ends after the same deadline, and after 30
  seconds at most.
- The response is read in parts and cut off at the cap (default 1048576 bytes). The process never holds more of the
  body than that.
- The adapter repeats a rate limit, a server fault or a network fault, with at most 3 tries and a jittered backoff.
  It does not repeat a request after a successful answer began, because that answer is billed. A connect timeout is
  a network fault.
  A timeout, an operator refusal and a permanent failure are not repeated inside the call.
- One limiter spaces the starts of all inference requests of the process (default 60 per minute). A second request
  starts no earlier than one interval after the first.

## Spend

- Each admitted call has one row in the usage ledger: purpose, provider, model, input tokens, output tokens,
  estimated cost in micro-US dollars and time. The row is written before the request starts, with the projection.
- An answer replaces the projection with its actual tokens. This includes an answer that fails the validation, the
  answer of a repair and a [cut off answer](#cut-off-answer) that names its tokens.
- A failed call keeps the projection when the provider can bill it: a timeout after the connection was made, a
  body above the cap, a connection that broke during a successful answer, and a successful answer that cannot be
  read. So does a call that was cancelled or whose process ended.
- A failed call that is taken as not billed leaves no row: an error status, or a connection that was never made or
  broke before an answer began.
- Before a call the ledger projects the request from the context size, the output token bound and the configured
  prices. The call is refused, and no request starts, when the projection passes any of the four ceilings of its
  limit. A refused call takes no turn of the request rate, so a refused import does not slow other work.
- A projection that is above a whole ceiling, also with nothing used, cannot fit in any window. No request is that
  large with the default ceilings, so the ceiling is too low or the price is too high. The call is refused as
  `budget_exhausted` and [waits alone](deferred-deliveries.md#when-it-is-tried-again) for a higher ceiling. A warning in
  the log names the work, the window and the measure. No `budget_reached` is raised, because the limit is not reached.
  Embeddings do not tell the two cases apart.
- There are two limits for analysis. New work and archive work never use the limit of the other, so the most that both
  can cost is the sum: by default 7 US dollars a day and 70 a month. The `purpose` of a ledger row says which limit
  paid: `inference` and `question` for new work, which a [question of a user](library-questions.md#money) is too, and
  `archive` for archive work.

| Ceiling (UTC) | New work | Archive work |
|---|---|---|
| Daily tokens | 2000000 | 800000 |
| Monthly tokens | 20000000 | 8000000 |
| Daily cost, micro-US dollars | 5000000 | 2000000 |
| Monthly cost, micro-US dollars | 50000000 | 20000000 |

- [Model usage](model-usage.md) shows the use of each limit and the ledger by day to the owner of the installation.
- The owner of the refused work gets one `platform.notification.raised.v1` of the class `budget_reached` for
  each limit (new work, archive work or embeddings), ceiling (tokens or cost) and window (UTC day or month). Its text
  names the limit. `knowledge.budget_notices` keeps the window that was
  told last, so a month raises one also after the outbox row is gone. When both windows refuse, it names the month.
  Another owner gets their own at their first refused call. The notification is best effort: when it cannot be
  queued, the next refused call raises it.
- Embeddings calls are counted apart, against their own ceilings. The cost ceilings use the configured prices, so a call
  can be refused while tokens are left, and the other way round: with a cheap model the token ceiling comes first.

### Price limit

- The configured price is also the most that a provider may charge. OpenRouter serves one model through several
  providers with different prices, so each request carries both prices as `provider.max_price` (`prompt` and
  `completion`, in US dollars for one million tokens) and OpenRouter skips a provider that asks more.
- The price `0` allows only free providers.
- When no provider is within the price, OpenRouter answers 404. This is `model_unavailable`, the same as for an unknown
  model: the work waits for the operator and the text is not at fault. The log then has the warning "the model is
  unknown, or no provider serves the model at the configured price" with the model and the configured prices.
- The limit covers the token prices only. The ledger does not count, and the limit does not stop, a cache write above
  the input price, a higher price for a long prompt or for a time of day, a fee for each request, or a fee of
  OpenRouter itself.

### Archive work

The fact alone decides, in one place (`AnalysisWork::of`). The length of the queue never does.

| Fact | Work |
|---|---|
| AI archive conversation or project | archive |
| Social post with `data_export` or `official_api`, and without an operation | archive |
| Social post with an operation, or with another way of acquisition | new |
| Document, note, repository request, channel recap | new |

- An operation says that a user waits, so it makes every post new work, also one that an import brought before. The
  waiting archive delivery of that post finds the finished analysis later and pays nothing.
- `official_api` is the synchronization of X bookmarks and of the own posts of Instagram and Threads. The fact does not
  tell a bookmark of today from an old one, so both are archive work. A new bookmark that waits while the archive limit
  is used is therefore not a fault.
- A repository request does not say where it comes from. The Catalog makes one for a repository that a user tracks and
  for its later changes, so every request is new work. A request without a user's `track` would need an origin in the
  fact before it could be archive work.
- A note does not say whether the first synchronization of a vault brought it, so a large vault uses the limit of new
  work.
- An analysis that a user asks for by hand is new work, also of an archive item. No route starts one today.

## Retry, repair and cancellation

- One delivery makes at most two recorded attempts, and each attempt makes at most the tries of the adapter. When
  every try gives a server fault, the delivery ends after exactly two attempts with no output.
- An invalid first response and a repair that recovers from a transport fault complete the run with two attempts and
  one result.
- A run that is cancelled during a call stays at `model_requested` with the open attempt recorded and no output. A
  later delivery completes it once and gives at most one accepted result.

## Attempt records and logs

- An attempt stores the provider, the model, the latency and, when there is one, the HTTP status and one failure class
  from the closed list.
- Logs carry only these facts. They never carry a credential, a prompt, source content or a response body.
- The credential is redacted in diagnostics, is never written to the database, and goes only into the
  authorization header.

## Configuration

- All settings come from strict `RATATOSKR__` environment keys: credential, base URL, model, prices, reasoning effort,
  output token bound, call deadline, request spacing and the four ceilings of each limit
  (`RATATOSKR__LIMITS__PROVIDER_*` for new work and `RATATOSKR__LIMITS__ARCHIVE_*` for archive work). Each has a finite
  default except the credential.
- An unknown key, a value that is not Unicode or an invalid value stops the startup. The message names the key and the
  rule and never the value.
- A credential needs a model id and the input and output price of that model. The price `0` is accepted for a free
  model; a missing price stops the startup, because the cost ceilings would never refuse a call. Without a credential
  the process and the default tests stay offline.
- A plain-text base URL is accepted only for a loopback host.
- `RATATOSKR__PROVIDER__OPENROUTER__REASONING_EFFORT` is one of `none`, `minimal`, `low`, `medium`, `high`, `xhigh` and
  `max`. It has no default. OpenRouter documents that a model which works with a reasoning budget gets a share of the
  output bound: 20 % for `low`, 50 % for `medium`, 80 % for `high`. It answers 400 to `none` when the model cannot
  switch the reasoning off. That is `request_invalid`, which rejects every text for good.

### Largest answers

The tokens of the largest answer that each schema accepts, in Russian and without reasoning. They were measured with
four tokenizers (`o200k`, Qwen 2.5, `cl100k` and an old Claude one), on compact and on indented JSON. A topic has no
limit in the schema and was taken as 80 characters.

| Family | Tokens |
|---|---|
| Repository, social post, note, archive project | 860–1790 |
| Article | 1870–3930 |
| Archive conversation | 3880–7360 |
| Channel recap | 4490–6820 |

With `low` about 6550 tokens of the default bound are left for the answer, and with `medium` about 4100. So `medium`
still holds each article, and `low` each family with all but the least efficient of the four tokenizers.

## Live check

- `cargo run --locked -p ratatoskr-knowledge --example live_model_check` checks the configured models. An operator runs
  it by hand. It spends real credit, needs no database, and its calls are not in the usage ledger.
- It sends the evaluation cases, three Russian articles, and one Russian case for each other family and the channel
  recap through the provider, with the prompt and the validation of the family. The invented sources are in
  `crates/knowledge/fixtures/live_check/`. Each case is one call without a repair. Its line gives the failed checks,
  the places of the schema that the answer broke, whether the content was bare JSON or in a code fence, the
  `finish_reason`, the provider that answered, the alphabet of the summary, the tokens, the latency and the cost.
- An answer whose summary has another alphabet than its source fails the check `language`. The service itself does not
  refuse such an answer.
- It embeds ten Russian and English texts and five queries, and says whether each query ranks its own text first. Three
  queries are in the other language. Without an embeddings key this part is left out.
- It never prints a prompt, a source text or an answer. The exit code is 1 when a case or a query failed.

Tests: `crates/knowledge/tests/openrouter.rs`, `crates/knowledge/tests/budget.rs`,
`services/knowledge/tests/ingest_bus/output_bound.rs`, `crates/knowledge/tests/live_model_check.rs`.
