# Search documents

The search entry of an accepted analysis, and how Edge and other internal callers search and browse the
entries of one tenant.

## Entries

- An accepted analysis creates one search entry for its source revision, with the document identifier, the
  title, the lead, the body and the newest accepted output. A run without an accepted output creates and
  changes nothing.
- A newer accepted output replaces the text and the output reference. An older output never replaces a newer
  one.
- A social, archive or note source is searchable as its current revision only
  ([knowledge ingest](knowledge-ingest.md)), and so is a [repository](repository-analysis.md). When the current revision
  is stored, the entries of the others leave in the same transaction, and their analyses stay readable by id.
- When a source has an earlier content again, the stored analysis of that content is shown without a model call.
- The entry of an article has the document title, or else its first heading, as title, the first paragraph as
  lead, and every other block as body. A list item is one line, indented by two spaces for each level. A table
  row is one line with ` | ` between its cells, the header first. The language of a code block is not searched.
- A page that is captured again with another content digest is a second document with its own entry, its own
  analysis and its own user content. The reader sees both, also when only the extraction changed and not the
  page. Knowledge does not merge them.
- The text of an entry is at most 300000 bytes. The title is kept first, then the lead, then the body.
- The entry of an archived conversation has the conversation title as title and the plain text of its messages as
  body: first the own text of every message, then the text of the
  [attachments](ai-archive-analysis.md#context), so a long attachment does not push a message out. When the own text
  alone is too long, the last messages are not searched. The lead is the first of these texts cut at 280 characters. It holds no identifier, role label or
  prompt scaffold, so a search for `conversation_id`, `message_id`, `family` or `role` finds nothing.

## Tenant scope

Every result, title, snippet, rank and count comes only from entries of the requested tenant. No search path
shows an entry of another tenant.

## Queries

- A query with text orders the matches by descending relevance. Ties go to the most recently updated entry,
  then to the entry identity. A match in the title ranks above a match in the body only.
- Each match has a rank above zero and a short snippet from the lead and body, with the matched words marked.
- Words match in any of their forms, in Russian and in English, and the caller names no language. A word of
  ASCII letters is stemmed as English and every other word as Russian, in the entry and in the query alike. The
  stop words of both languages are ignored, and `ё` equals `е`.
- A word with a Latin letter outside ASCII, such as `cafés`, matches only in the same form.
- The match, the rank and the snippet use the same rules, on the text path and in the text leg of the
  [hybrid ranking](embedding-search.md).
- A missing, empty or blank query browses the entries, the most recently updated first. The results have no
  snippet and no rank.

## Read state

- Each result names the newest accepted output as `analysis_id` and its effective `read_state`, `read` or
  `unread`. An output without an `analysis_user_states` row is `unread`. A state on an older output does not
  change the newer one.
- An optional filter takes `read` or `unread`. It applies after the tenant scope and before ranking, order,
  offset, limit and `has_more`. A filtered page is therefore full when enough entries match, and it keeps their
  relative order.
- The state rows of another tenant never change a result or a page boundary.

## Tag

- An optional `tag_id` keeps the entries whose newest accepted output has this [tag](user-content.md). It applies
  where the read state applies, in the text leg and in the vector leg, before each leg takes its candidates. An old
  analysis with the tag is therefore found behind any number of better matches without it.
- An unknown tag and the tag of another tenant give an empty page, not an error.
- When the source gets a newer analysis, the entry shows that one, and the tag
  [follows](user-content.md#a-newer-analysis-of-the-same-source).

## Endpoint

- The API listener serves `GET /internal/search`. The operator listener does not.
- The parameters are `tenant` (required), `q`, `read_state`, `tag_id`, `limit` (1–100, default 25) and `offset` (0 or
  more). An unknown parameter is refused.
- The response is JSON with `results` and `has_more`. A result has `analysis_id`, `owner_context`,
  `document_id`, `title`, `snippet`, `rank` and `read_state`.

| Status | Error | Cause |
|---|---|---|
| 400 | `missing_tenant` | No tenant. |
| 400 | `invalid_parameters` | A value is out of range or not in the closed set. It is never clamped. |
| 500 | `search_unavailable` | The search store failed. |

An invalid request fails with an explanation before any database work, and an error never tells anything about
another tenant.
