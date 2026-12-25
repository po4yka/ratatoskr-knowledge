# AI archive analysis

How Knowledge analyses archived ChatGPT and Claude conversations and projects, and how an archive deletion
removes what was derived. [Knowledge ingest](knowledge-ingest.md) describes the delivery of the events.

## Admission

- Knowledge takes archive content only from the published archive lifecycle events, through a durable inbox.
  It never reads the tables of an archive service.
- `ai_archive.conversation.added.v1` and `ai_archive.conversation.updated.v1` leave one receipt with the
  exact payload and the archive provenance, and queue one analysis of that conversation revision.
- Only a newer observed revision becomes the current one. A redelivery or an older revision creates no
  second analysis and no charge, and search never goes back to an older revision.

## Grounding

- The family has its own versioned prompt, context builder and schema. The provider sees only the selected
  conversation or project.
- The summary cites 1–20 message identities, and each decision cites one. A response that cites a message
  outside the selected conversation is rejected with a recorded validation failure, and it creates no
  accepted result and no search entry.
- An accepted result is searchable for the owning tenant only.

## Spend

An archive call is checked against the limit of [archive work](real-model-providers.md#archive-work) before it is
made, and never uses the limit of new work. When the limit is used, the provider is not called and the item
[waits in the database](deferred-deliveries.md).

## Completion

- `knowledge.ai_archive_analysis.completed.v1` is published only for an accepted analysis of a conversation.
- The payload names the archive, the owner, the exact conversation and its immutable content digest, which
  is the digest that the search entry uses.

## Deletion

- `ai_archive.subject.tombstoned.v1` deletes the Knowledge-owned source revisions, analyses, search entries
  and embeddings of the named subject. They are gone when the receipt commits.
- `reason = "user_requested"` has the same tenant and subject scope as every other reason. It never widens
  the scope, never restores a source and never allows a deletion in another tenant.
- The event identity makes a tombstone idempotent: a second delivery deletes nothing more. A sibling
  conversation stays searchable.
- A tombstone whose owner is not the stored owner of the subject records no deletion and changes the data of
  neither tenant.
- A late repeat of a tombstone cannot reach a later import: ChatGPT and Claude give an archive, a conversation, a
  project and an Artifact a new id when they import it again after a deletion.
- An object that is missing from a later export is not deleted. Only an explicit tombstone removes data.
