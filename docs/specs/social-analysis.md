# Social analysis

How Knowledge analyses one normalized post of X, Threads or Instagram, and what counts as evidence for it.
[Knowledge ingest](knowledge-ingest.md) describes the delivery of the events.

## Admission

- A published captured or updated fact is validated and bound to the immutable content digest of its
  snapshot. The snapshot keeps its platform and capture provenance.
- One family, version and source input has at most one analysis identity. A newer snapshot creates one new
  identity. A redelivery creates no second run and no second spend.

- The acquisition says how the post came, for example `sent_link`. It changes nothing in the analysis.
- A post without text, or with only white space, is accepted and not analysed: no run, no provider call and no search
  entry. It becomes the current revision only while no revision with a text is known, so it hides no analysis and stops
  none that waits. Search and the [analysis of a source](analysis-read.md#the-analysis-of-a-source) keep the last text.
- `operation_id` in the fact means that a user waits for the post. Knowledge ends that operation once, as [the operation
  of a capture](knowledge-ingest.md#the-operation-of-a-capture) says, also for a post without text or a removed one.
- A post that the user [removed from the library](library-removal.md) returns only with an `operation_id`, so a
  synchronization does not bring it back.

## Grounding

- The family has its own versioned prompt, context builder and schema. The provider sees the platform, the
  source identity and the text of the post.
- `summary` has 1–2000 characters, `topics` at most 12 items, `evidence_excerpt` 1–500 characters, and
  `confidence` is `grounded` or `limited`. An unknown field is refused.
- `evidence_excerpt` must be an exact part of the post text. Linked material is external context, never
  evidence for the post.
- A response that quotes text outside the post is rejected, and no search entry is created.
- An accepted analysis and its search entry keep the source identity and the content digest, and only the
  owning tenant sees them.

## Completion

`knowledge.analysis.completed.v1` is published once for each accepted analysis of a snapshot. It names the owner,
the source and the content digest, and carries no text.

## Spend

A social call is checked against the [budget ledger](real-model-providers.md#spend) before it is made. A post of an import
or a synchronization that no user waits for uses the limit of [archive work](real-model-providers.md#archive-work), and
every other post the limit of new work. When that limit is used, the provider is not called and the event
[waits in the database](deferred-deliveries.md).
