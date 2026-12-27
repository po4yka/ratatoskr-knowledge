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

- A run is unique by tenant, source revision, analysis contract, prompt version, context builder version,
  model policy and repeat number.
- The same request again returns the existing run. It creates no attempt and no second result. Of several runs of one
  identity it is the newest one with an accepted output, or else the newest one.
- The number is 0 for the first run. Only a user makes a run with the next number, in two ways:
  - with a [repeat](library-reanalysis.md) of an item that has an analysis;
  - with a new send of a page or a post whose analysis failed for good. A later delivery of the same operation finds
    that run again, and a delivery without an operation makes none.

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
  provider fault, a spend budget refusal, a refusal that an operator can fix, or an answer that the output
  bound cut off. Any other failed run stays failed.
- One executor holds a run at a time, through a per-run advisory lock. Another executor gets a conflict
  and changes nothing.

## Attempts

- Each provider call has one attempt row. Ordinals are unique in a run and increase.
- A row holds the reason (`initial`, `retry` or `repair`), the provider, the model, the model policy, the
  provider request identifier when known, the raw response reference when received, the token usage, the
  duration and a safe outcome with its error class or validation code.
- A repair after an invalid response leaves two ordered rows. Both keep their outcome and their raw
  response reference.
- The repair is the first request with one fixed text after the task. The model does not see its rejected answer, so the
  text gives the validation code and states the rule that belongs to it. It holds nothing of the answer.

| Validation code | Rule that the repair states |
|---|---|
| `json_syntax` | one JSON value, no code fence and no text around it |
| `schema`, `decode` | every required property, no other property, the limits of items and characters |
| `nul_character` | no U+0000 in a string |
| `citation` (article) | only an index of a supplied block, each once for a key point |
| `excerpt` (repository, social post, archive project, note) | the [rule of the passage](#rules-that-the-prompts-share) |
| `message_id` (archive conversation) | only an id of a supplied message |
| `evidence` (repository) | when `readme_evidence` is `present` and when `absent` |
| `wordless`, `language`, `unfinished` | the [rule for the own texts](#rules-for-the-own-texts-of-the-model) |
| `grounding` (channel recap) | only a supplied `revision_ref`, no repeated warning, no link |

- An answer with U+0000 in a string is invalid (`nul_character`) and gets its one repair, because PostgreSQL
  cannot store that character. A channel recap records the same answer as `schema`.

## Rules that the prompts share

- Each family has its own task, and a shared rule is one file under `prompts/shared/`, so it is the same everywhere.
- The language rule goes to every family but the channel recap, whose command names the language. The model writes its
  summary, key points, topics and decisions in the main language of the source. Names, code and quotes stay as they are.
- The rule of the passage goes to every family that has an `evidence_excerpt`. The excerpt is one continuous passage,
  copied character by character from one place, about one sentence long. It has no joined parts, no ellipsis in place of
  words and no field label.
- The validation checks the passage. An excerpt that is not an exact part of the source is refused
  and never corrected, also when only the white space differs.

## Rules for the own texts of the model

These rules hold in every family and in the [answers to questions](library-questions.md#checks-of-an-answer). They never
look at a quoted excerpt. Stored texts are not checked again.

- **`wordless`:** each text has a letter or a digit. This holds for a summary, key point, decision, topic, headline, label
  and title.
- **`unfinished`:** a summary, key point or decision does not break off. It breaks off when it ends in `{`, `[`, `(`, `:`,
  `,` or `;`. It also does when it does not end a sentence and has its maximum length, or holds the end of an earlier
  sentence. A closing quote or bracket can follow the end of a sentence. A short word before the mark, as in `Dr. Smith`,
  and a small letter after it are no end of a sentence. A text without any sentence end, such as `--days`, is good.
- **`language`:** the summary, and the other sentences together, are in the script of the source. Only Cyrillic and Latin
  are told apart. The rule refuses a text of at least 40 letters when three quarters of them are of the other script. The
  source says a script when it has at least 40 letters and 90 % of them are of one script. Code, addresses and the names
  of our own fields do not count. A mixed source asks for no script, and neither does a conversation whose attachments
  change the result.
- The command of a channel recap names its language, so the posts do not decide it.

Tests: `crates/knowledge/tests/prompt_rules.rs`, `crates/knowledge/tests/text_rules.rs`.
