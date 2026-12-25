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
| No call: larger than a whole spend ceiling | `size_limit` | permanent |

Each classified answer keeps its HTTP status.

## Transport limits

- Each call has a deadline (default 30000 ms). A stalled server gives a transient `timeout`.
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
- An answer replaces the projection with its actual tokens. This includes an answer that fails the validation and
  the answer of a repair.
- A failed call keeps the projection when the provider can bill it: a timeout after the connection was made, a
  body above the cap, a connection that broke during a successful answer, and a successful answer that cannot be
  read. So does a call that was cancelled or whose process ended.
- A failed call that is taken as not billed leaves no row: an error status, or a connection that was never made or
  broke before an answer began.
- Before a call the ledger projects the request from the context size, the output token bound and the configured
  prices. The call is refused, and no request starts, when the projection passes any of the four ceilings of its
  limit. A refused call takes no turn of the request rate, so a refused import does not slow other work.
- A projection that is above a whole ceiling, also with nothing used, cannot fit in any window. The call is refused for
  good, as `size_limit`: the run fails, the work does not wait, no `budget_reached` is raised, and a warning in the log
  names the work, the window and the measure. A higher ceiling later does not bring that work back. So a ceiling below
  the size of one request is not a way to pause the analysis. Embeddings wait also in this case.
- There are two limits for analysis. New work and archive work never use the limit of the other, so the most that both
  can cost is the sum: by default 7 US dollars a day and 70 a month. The `purpose` of a ledger row says which limit
  paid: `inference` for new work and `archive` for archive work.

| Ceiling (UTC) | New work | Archive work |
|---|---|---|
| Daily tokens | 2000000 | 800000 |
| Monthly tokens | 20000000 | 8000000 |
| Daily cost, micro-US dollars | 5000000 | 2000000 |
| Monthly cost, micro-US dollars | 50000000 | 20000000 |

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
| Social post with `data_export`, `official_api` or `legacy_import`, and without an operation | archive |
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

- All settings come from strict `RATATOSKR__` environment keys: credential, base URL, model, prices, output token
  bound, request spacing and the four ceilings of each limit (`RATATOSKR__LIMITS__PROVIDER_*` for new work and
  `RATATOSKR__LIMITS__ARCHIVE_*` for archive work). Each has a finite default except the credential.
- An unknown key, a value that is not Unicode or an invalid value stops the startup. The message names the key and the
  rule and never the value.
- A credential needs a model id and the input and output price of that model. The price `0` is accepted for a free
  model; a missing price stops the startup, because the cost ceilings would never refuse a call. Without a credential the process and the default tests stay offline.
- A plain-text base URL is accepted only for a loopback host.
