# Analysis read

How a caller reads one accepted analysis, and the exact document that this analysis was made from.

## Routes

| Route of the API listener | Returns |
|---|---|
| `GET /internal/analyses/{analysis_id}?tenant=<tenant>` | the validated result, its provenance and its citations |
| `GET /internal/analyses/by-source?tenant=<tenant>&family=<family>&source_id=<id>` | the analysis that search shows for a source |
| `GET /internal/analyses/{analysis_id}/document?tenant=<tenant>&offset=<n>` | one page of the document |

- `analysis_id` is the identity that `/internal/search` returns. The reference `analysis:<id>` of a repository
  completion fact names the run, which is another identity.
- Access is the same as for `/internal/search`: the listener is loopback only, and `tenant` is required. The database
  query filters by tenant.
- An unknown identity, the identity of another tenant and the identity of a channel recap get the same 404.
- Every response has `Cache-Control: no-store`. An unknown query parameter is refused.

| Status | `error` | When |
|---|---|---|
| 400 | `missing_tenant`, `invalid_analysis_id`, `invalid_parameters` | the request is wrong |
| 400 | `invalid_family`, `invalid_source_id` | the request for a source is wrong |
| 404 | `analysis_not_found` | the tenant has no such accepted analysis |
| 404 | `source_removed` | the user removed the source from the library, and it [stays out](library-removal.md) |
| 404 | `analysis_waits` | the source has no analysis to show, and one [waits](deferred-deliveries.md) |
| 502 | `analysis_integrity` | the stored result breaks its contract, or cites a block that its document does not have |
| 503 | `analysis_unavailable` | the database failed |

## The analysis of a source

`GET /internal/analyses/by-source` leads from a source to the analysis that search shows for it now. The body has
`analysis_id`, `title` as search shows it, and `analyzed_at`.

| `family` | `source_id`, always a UUID |
|---|---|
| `repository` | `repository_id` of the Catalog, not the numeric id of GitHub |
| `social` | `social_source_id` |
| `ai_archive_conversation` | `ai_conversation_id` |
| `ai_archive_project` | `ai_project_id` |
| `note` | `file_id` |

- An `article` is refused with `invalid_family`. Another text of a page is another document, so a page has no one
  identity here.
- An older analysis is served while a newer revision waits or is analysed. The answer does not say that a newer one
  comes.
- `analysis_waits` covers a delivery that waits for a spend budget or an operator. A source whose first delivery is
  still on the bus, is analysed at this moment or failed for good gets `analysis_not_found`. So does a post that never
  had a text, because nothing waits for it.
- A newer capture of a post without its text changes nothing here: the analysis of the last text is served.

## Analysis

The body has `analysis_id`, `family`, `contract_version`, `prompt_version`, `context_builder_version`, `provider` and
`model` of the accepted answer, `owner_context`, `document_id`, `title` (string or null), `analyzed_at` (an instant in
UTC in the form of the contracts, without a zero at the end of the fraction), `result`, `citations`, `tags`,
`read_state` and `favorite`, `source_url` when there is one, and `newer_analysis_id` when there is one. It is at most 262144 bytes.

- `tags`, `read_state` and `favorite` are the [user content](user-content.md) of the tenant on this analysis. `tags` is
  a list of `{tag_id, name}` by name. It can have more than 100 entries after a move to a newer analysis. Without a
  state row, `read_state` is `unread` and `favorite` is false.
- `source_url` is the `source_address` of the Document IR of an article, when it starts with `http://` or `https://`.
  Every other family and every other address has no such field.
- `newer_analysis_id` is the analysis that search shows for the source now, when it is another one. An older analysis
  stays readable after a [repeat](library-reanalysis.md) and after a newer text.
- `result` is validated again, on every read, against the schema and the type of its contract version.
- A citation is `{path, block_id}`. `path` is a JSON Pointer into `result`; `block_id` is a block of the document. One
  path can have several citations.

| `family` | `contract_version` | Cited paths | Blocks of the document, as `block_id` (`kind`) |
|---|---|---|---|
| `article` | `article_v1` | `/key_points/N` | the Document IR blocks with their own ids ([kinds and fields](https://github.com/po4yka/ratatoskr-contracts/blob/main/docs/specs/document-blocks.md)) |
| `repository` | `repository_analysis_v1` | `/evidence_excerpt` | `full_name` (`heading`), `description`, `primary_language` (`paragraph`), `readme` (`markdown`) |
| `social` | `social_analysis_v1` | `/evidence_excerpt` | `post` (`paragraph`) |
| `ai_archive_conversation` | `archive_analysis_v1` | `/summary`, `/decisions/N` | one block for each message, with the message id (`message` with `role`) |
| `ai_archive_project` | `archive_project_analysis_v1` | `/evidence_excerpt` | `title` (`heading`), `description`, `instructions` (`paragraph`) |
| `note` | `note_analysis_v1` | `/evidence_excerpt` | `note` (`markdown`) |

- An excerpt is cited to the first block that contains it.
- A block that the source does not have is absent.
- `role` is `user`, `assistant`, `system`, `tool` or `unknown`. The text of a message is its text and Markdown parts,
  joined by a newline; a message with neither has an empty text.
- The [channel recap](channel-digest-recap-analysis.md) has no document in Knowledge. Its result keeps its own route
  with its own secret.

## Document

- The accepted output stores the document in its own row, in the transaction that accepts the result. A later
  extraction of the same source makes another analysis with another document, and changes no stored one.
- The body has `analysis_id`, `document_id`, `title`, `language` (both can be null), `blocks` and `next_offset`.
- A block has `block_id`, `kind`, the fields of its kind, `in_context` and `continues`. `in_context` is false for a
  block that did not fit into the model context, and for a message of a
  [conversation](ai-archive-analysis.md#context) of which only a part fit. A citation can name such a message.
- A page is at most 262144 bytes. `next_offset` is the `offset` of the next page, or null on the last page. An `offset`
  after the end gives no blocks.
- A block with more than 32768 bytes of text, of list items or of table rows becomes several entries with the same
  `block_id`. `continues` is true when the next entry holds more of the same block. The `text`, the `items` or the
  `rows` of the entries together are the exact block, and each entry repeats all other fields, such as `header`.
- An item or a row is never cut. If one alone does not fit a page, the document cannot be read, and the answer is 502
  `analysis_integrity`.
- `language` of a code block is the string that the page declared. A caller must escape it.
- U+0000 in an article, a note or a README is a space in the document. PostgreSQL cannot store that character. The
  replacement happens before the context is built, so the model, the citations and search have the same text. The
  content digest stays the digest that the source owner published.
- The title is the title at the time of the analysis. The title in search can be newer, for example after a note was
  renamed.
- The document goes with its output in a [deletion](privacy-deletion.md).
