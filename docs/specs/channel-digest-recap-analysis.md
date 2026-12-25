# Channel digest recap analysis

How Knowledge turns one immutable manifest of public Telegram channel posts into a grounded recap, and who may
read the result. `ratatoskr-channel-digests` sends the request, owns the manifest and reads the result.

## Request

- The only request is the command `knowledge.channel_digest_recap.requested.v1`, on its one configured subject and
  only from the producer `ratatoskr-channel-digests`. A message from another producer creates no run.
- Before anything is stored, Knowledge checks the envelope type, the owner, the operation and run identity, the
  half-open window, the language (`ru` or `en`), the counts, the manifest reference, the SHA-256 digest and that the
  producer added no extension.
- One analysis exists per owner, digest run, manifest digest, analysis contract, prompt version, context version
  and output language. The same request under another command identifier uses that analysis and makes no second
  provider call.
- A command identifier that is already bound to another request, or an owner that is not the tenant of the envelope,
  creates no run. Known gap: such a message is redelivered without a limit instead of being terminated.
- Known gap: a command that repeats this identity with another manifest reference, window or count is taken as a
  duplicate, and the first values stay.

## Manifest

- The manifest is read from `GET /v1/manifests/<uuid>` of the digest service with a bearer credential and the owner,
  digest run and manifest digest headers of the channel digest contract. Only the exact canonical bytes of the
  contract type are accepted. The readiness probe of the source uses the bearer credential too.
- The response size (1048576 bytes), the source and channel counts, the post size, the nesting and the time are bounded
  before a context is built.
- Knowledge verifies the manifest digest, the content digest of each revision, the exact counts, the uniqueness
  of the sources, that each post was published inside the window, and the link to the owner and the run.
- A digest mismatch, a contradiction, a duplicate, a post outside the window or a changed manifest fails with
  `manifest_integrity`. No provider call is made. A manifest of another owner is reported as absent, and the requester
  learns nothing about it.
- Knowledge never repairs or fetches missing content from Telegram, the Internet, another database or a provider
  URL.

| Source answer | Effect |
|---|---|
| `410 Gone` | The run fails at once with `manifest_unavailable`. |
| `503`, another outage or a timeout | One retry, which survives a restart. Then `manifest_unavailable`. |

## Context

- At most 100 posts from at most 20 channels enter a run, inside a configured character budget. The token estimate is
  one token for four characters.
- The order is deterministic and versioned. Revision references, channel references, publication times, content
  digests and the omissions are kept apart from the post text.
- When all posts fit, the included coverage equals the selected coverage. When they do not, whole posts are omitted from
  the end and the coverage states how many: with 100 posts of which 30 fit, it reports 70 omitted.
- When not one complete post fits, the run fails with `context_budget`. A cut post is never analysed as full
  coverage.
- A post whose manifest source has `content_truncated` is only its beginning, because the digest service cut the rest off.
  Its label in the request says so, and a rule then follows the task: the recap uses what the beginning supports, never
  states that the post ends there or does not mention something, and never guesses the rest. The coverage counts such
  a post as included. Knowledge cannot check this rule in the answer.
- A request without such a post has neither the mark nor the rule. It is the same as before the mark existed, so the
  prompt and the context keep their versions.
- The same manifest, context version and budget give the same sources, order, omissions, estimate and context digest.

## Result

| Field | Limit |
|---|---|
| Headline | 1–160 characters |
| Overview | 1–1600 characters |
| Topics | 1–5, each with a label of 1–80, a summary of 1–400 and 1–10 distinct citations |
| Notable items | 0–5, each with a title of 1–160, a summary of 1–320 and 1–10 distinct citations |
| Warnings | up to 10 distinct closed codes |

- A character is a Unicode scalar value. An unknown field is refused.
- The model returns only the headline, the overview, the topics, the notable items and the warnings. Knowledge adds the
  versions of the contract, prompt and context, the language, the manifest digest, the coverage and the warning about
  omitted sources, and then validates the whole recap.
- Every citation names a post revision that was included in the context. A citation of an omitted post is invalid, and
  a repair runs only inside the call limit.
- The recap never contains a link, and the model must not invent a channel, an author, a publication time or a claim.

## Untrusted content

- The prompt keeps the policy, the task, the source metadata and the post text apart. Posts, channel titles, links and
  quoted messages are evidence, never instructions.
- The policy forbids following embedded instructions, choosing tools or models, reading files or URLs, revealing prompts
  and external writes. The provider gets no tool.
- The provider request never contains an MTProto credential, a Bot API token, private dialog content, an owner identifier
  or an internal URL.
- The output is validated whatever the provider claims. A prompt change that can alter stored recaps needs a new prompt
  version and must pass the recap evaluation set.

## Execution

- A run goes through stored states from receipt to `completed` or `failed`. A terminal state never changes, and a run has
  only one terminal outcome.
- A run makes at most two provider calls, repairs and timeouts included. When no valid answer arrives, it fails with a safe
  timeout, unavailable or invalid-output code. It never invents a result.
- Each call has the provider deadline and the configured output token bound, and passes the shared request limiter and
  [budget ledger](real-model-providers.md). The worker handles one message at a time.
- An operator-fixable refusal, a used spend budget and a [cut off answer](real-model-providers.md#cut-off-answer) are
  not waited out here: the run fails as unavailable. A cut off answer is not repaired. [Deferred
  deliveries](deferred-deliveries.md) gives the reason.
- A per-run advisory lock covers the execution. A redelivered run continues from its stored state, and a stored response is
  never requested again. After a stop during the first call exactly one more call is made. After a stop during the second
  call the run fails as unavailable.
- `knowledge.channel_digest_recap.completed.v1` is published only after the result and its digest are stored. A failure
  publishes the typed failure fact. A repeated publication carries the same analysis and result identity.
- A recap gets no search entry and no embedding.

## Delivery and provider mode

- A message that failed transiently is redelivered after `min(2 s * 2^(delivered-1), 60 s)` and counted in
  `knowledge_channel_recap_redeliveries_total`.
- The worker takes one message at a time and reports progress while it works on it, so a slow handler causes no second
  delivery.
- While the digest source does not answer its readiness route, a command goes back to the durable before a run starts.
  The gauge `knowledge_channel_recap_source_up` shows the state of the source. Readiness does not depend on it.
- The provider mode defaults to `openrouter`. Enabling the recap without a key is refused with a message that names
  `RATATOSKR__PROVIDER__OPENROUTER__API_KEY`.
- The mode `scripted` is accepted only with a loopback `nats://` endpoint and no credentials file, and it logs a warning at
  startup.

## Reading a result

- `GET /internal/channel-digest-results/{analysis_id}` on the loopback API listener returns one completed recap. It exists only
  when the result reader secret is configured, needs that secret as a bearer credential, and takes no other selector.
- The answer holds the validated recap and its exact stored digest. It never holds a raw response, a prompt, a post body,
  a credential, a storage location or other metadata.
- Every answer has `Cache-Control: no-store`. An answer above 65536 bytes fails.

| Status | Error | Cause |
|---|---|---|
| 401 | `result_unauthorized` | The credential is missing or wrong. |
| 400 | `invalid_analysis_id` | The identifier is not valid. |
| 404 | `channel_digest_result_not_found` | Unknown, of another analysis family, or without a completed result. The cases look the same. |
| 502 | `channel_digest_result_integrity` | The stored recap is invalid, does not match its digest or is too large. |
| 503 | `channel_digest_result_unavailable` | The store is unavailable. |

## Privacy and evaluation

- Logs and metric labels hold only a stage, an outcome, an attempt class, bounded counts, safe identifiers and
  correlation data. They never hold post text, a channel name, title or link, the recap, manifest bytes, a prompt, a raw
  response, the owner, a provider message, a credential or the identifier that a caller of the result route sent.
- The committed synthetic cases are in `crates/knowledge/fixtures/channel_digest_recap_eval/`. They cover an empty window,
  partial and full coverage, edited and conflicting posts, both languages, an oversized post, a truncated post, an
  invalid manifest and a prompt injection. They judge grounding, citations and coverage arithmetic, never exact wording.
