# AI archive analysis

How Knowledge analyses archived ChatGPT and Claude conversations and projects, and how an archive deletion
removes what was derived. [Knowledge ingest](knowledge-ingest.md) describes the delivery of the events.

## Admission

- Knowledge takes archive content only from the published archive lifecycle events, through a durable inbox.
  It never reads the tables of an archive service.
- `ai_archive.conversation.added.v1` and `ai_archive.conversation.updated.v1` leave one receipt with the
  exact payload and the archive provenance, and queue one analysis of that conversation revision.
- Only a fact with a greater event id becomes the current one, whatever archive it names. The import time does not
  decide ([order of revisions](knowledge-ingest.md#order-of-revisions)). A redelivery or an older revision creates no
  second analysis and no charge, and search never goes back to an older revision.
- A conversation or project that the user [removed from the library](library-removal.md) stays out, whatever a later
  import says, until the user brings it back. Such a fact leaves no receipt.

## Grounding

- The family has its own versioned prompt, context builder and schema. The provider sees only the selected
  conversation or project.
- The summary cites 1–20 message identities, and each decision cites one. A response that cites a message
  outside the selected conversation, or one of which the provider received nothing, is rejected with a recorded
  validation failure, and it creates no accepted result and no search entry.
- An accepted result is searchable for the owning tenant only.

## Context

- The context of one conversation is at most 100000 characters (`ARCHIVE_CONTEXT_CHARACTERS`), with the identifiers
  and the roles. The limit is fixed in the code and is a part of the recorded context builder version,
  `archive_context_v1-max-characters-100000`.
- That is about 25000 tokens of English and 3% of the default daily archive limit. Text that needs one token for each
  character still fits a model with a window of 131072 tokens. Text that needs more than that may not.
- The own text of all messages comes first, in order. The text of the attachments follows, also in order, each with
  the id of its message, and takes what is left. The first one that does not fit is cut at its end and the later ones
  are left out.
- When the own text alone is too long, the beginning and the end of the conversation stay, each with half of the
  space, and no attachment is included. The message at each edge of the gap can be cut.
- The context says where a part of the conversation or the rest of the attachments is missing.
- An attachment is a text or Markdown part whose first line is `Attachment: <name>` or `Attachment without a name`, as
  the archive services write it. A person can write the same line; the part is then only ordered like an attachment.
- The [analysis document](analysis-read.md#document) keeps the full text of every message. `in_context` is false for a
  message whose text was not sent, or not all of it. The completion fact does not tell of a cut.

## Spend

An archive call is checked against the limit of [archive work](real-model-providers.md#archive-work) before it is
made, and never uses the limit of new work. When the limit is used, the provider is not called and the item
[waits in the database](deferred-deliveries.md). A call that is [larger than a whole limit](real-model-providers.md#spend)
waits for a higher limit.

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
- The deleted text can also be in a revision that was announced under another archive, because a fact describes the
  conversation as it stood. The tombstone does not remove that revision. The fact with which the archive service
  repairs the conversation or project does:
  - A fact is a repair when the owner has a tombstone of an archive whose event id is between those of the previous
    head and the fact, and whose `observed_at` is not before the `imported_at` of the fact. A repair names an archive that
    was imported before the deletion, and a later import carries its own later time. Without a previous head, because
    the tombstone took it, each earlier tombstone counts. A tombstone that arrives after its repair, because it
    failed at first, finds the repair among the stored deliveries and removes the same.
  - One transaction moves the head and removes the search entries, projection inputs, embeddings, analyses, attempts,
    waiting deliveries and inbox snapshots of the earlier revisions. The raw responses and the source snapshots are
    erased before the new analysis. Until that analysis is accepted, the conversation has no search entry.
  - An earlier analysis stays when its messages have the digest of the repair and its title is the same. It answers
    again without a second model call.
  - The tags, the favorite and the collection places move to an analysis that stays. When none stays they wait for the
    next analysis. The highlights, the read state and the feedback of a removed analysis go with it.
  - A redelivery of the repair removes nothing more. It finishes the erasure and the analysis. A repair that a later
    import overtook removes the same and leaves the later head.
- What the user keeps also waits when the tombstone of an archive removes the analysis that holds it, because the repair
  comes after the tombstone, and Knowledge does not know which conversations it will bring back:
  - Only ids wait: the owner, the conversation or project, the tag, the collection with the position, and the favorite.
    No title and no text stays with them.
  - They move to the next analysis of the same source in the transaction in which search starts to show it. A tombstone
    that arrives after its repair gives them at once to the analysis that search shows.
  - A failed analysis changes nothing. They go on waiting for the next one as long as the source has a current fact.
  - A source without a current fact is gone. Its labels are deleted by the hourly pass 8 days after the last archive
    tombstone that removed its analysis or its current fact. The streams keep a message for 7 days, so no repair is later.
  - The tombstone of the conversation or project itself and the deletion of the tenant delete them at once.
  - [User content](user-content.md#labels-that-wait-for-an-analysis) says what the lists show meanwhile.
- Any other fact that becomes the head after such a tombstone, for example of a later import, leaves the previous head
  with its search entry, its analysis and what the user keeps, until the new analysis is accepted. The archive service
  guarantees that the last fact after a deletion holds nothing that was deleted. The revisions before the previous
  head are removed, also when search still shows one because the previous head waits for its analysis. When the
  tombstone took the head, nothing earlier stays.
- A fact that a later import causes can name an earlier archive, because the import completed the files of its
  conversation. It then counts as a repair and removes more than it must.
- Without such a tombstone the previous analysis stays searchable until the new one is accepted.
- A tombstone whose owner is not the stored owner of the subject records no deletion and changes the data of
  neither tenant.
- A late repeat of a tombstone cannot reach a later import: ChatGPT and Claude give an archive, a conversation, a
  project and an Artifact a new id when they import it again after a deletion.
- An object that is missing from a later export is not deleted. Only an explicit tombstone removes data.

Tests: `crates/knowledge/tests/archive_repair.rs`, `crates/knowledge/tests/waiting_labels.rs`,
`services/knowledge/tests/ingest_bus/tombstone.rs`.
