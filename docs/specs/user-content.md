# User content

The tags, collections, read state, favorites, highlights and feedback that a user keeps on accepted analyses.
Edge calls these operations for the signed-in owner.

- All user content belongs to one tenant. A target of another tenant gives the same "not found" answer as a
  target that does not exist, and nothing changes.
- No operation changes an analysis or its evidence.

## Tags and collections

- A tag name is trimmed and has at most 128 characters. It is unique in its tenant when lowercase.
- A collection name is trimmed and has at most 256 characters. It is unique in its tenant when lowercase.
- A name with U+0000 is invalid. Creating or renaming to the name of another tag or collection is a conflict and never
  a merge. A tag or a collection can change the case of its own name.
- An analysis has at most 100 tags. One more is a conflict.
- Deleting a tag removes it from every analysis. Deleting a collection removes its items. Neither deletes an analysis.
- Removing a tag that the analysis does not have, or an item that is not in the collection, is "not found".
- Merging two tags is atomic, and an analysis that had both keeps one tagging.
- Collection items have a stable explicit order. When one item moves, the others keep their relative order.
- Positions are 0, 1, 2 and so on without a gap. A removal closes its gap. The deletion of an analysis removes its items;
  a list then counts the positions again, and the next change of the collection stores them. Changes of one collection
  run one after the other.

## A newer analysis of the same source

- A tag, the favorite and a place in a collection belong to the source. When [search](search-documents.md) starts to show
  another analysis of the source, they move to it from all other analyses of the source, in the same transaction.
- The place in the collection keeps its position. What the shown analysis has already, it has once and in its own place.
  Of several older places in one collection, the first one stays. A move can give an analysis more than 100 tags.
- The read state and the highlights move only between two analyses of the same text, which a
  [repeat](library-reanalysis.md) makes. A newer text is unread, and a highlight names the text of one document. Of two
  equal highlights one stays. Feedback stays with the analysis that it judges.
- An older revision that finishes late is not shown, so nothing moves to it. A request without an accepted analysis
  moves nothing.
- A page that is captured again with another content is another document with its own entry. Nothing follows there.
- A change that names an older analysis is kept on that analysis, and moves with the next analysis of the source.
- An item that names a source revision stays on that revision.
- When the repair after an archive deletion [removes an analysis](ai-archive-analysis.md#deletion), the tag, the favorite
  and the place move to an earlier analysis of the text that is left. When there is none, they wait.

Test: `crates/knowledge/tests/library_follows_source.rs`.

## Labels that wait for an analysis

The tags, the favorite and the collection places of an archived conversation or project
[wait](ai-archive-analysis.md#deletion) when the deletion of an archive removed the analysis that held them. They move to
the next analysis that search shows for the source.

- No list, count or search shows what waits. `item_count` of a tag or a collection counts only analyses, and items that
  name a source revision. The positions of a collection are 0, 1, 2 and so on over the items that the list shows.
- A waiting place stays between its neighbours. An added or moved item takes the place of the item that the list shows at
  its position, and that item and the waiting places after it shift. An item that is added at the end comes after the
  waiting places. When the analysis is there, the list shows it at the place that waited.
- When the user adds the new analysis to the collection before it takes over the place, its own place stays.
- The deletion of a tag or a collection deletes what waits in it. A merge of two tags moves the waiting taggings too.
- The user cannot see or remove a single waiting label. A tag that is removed from the new analysis is gone.
- What waits for a source that is gone is deleted.
- An item that names a source revision does not wait. It goes with that revision.

Test: `crates/knowledge/tests/waiting_labels.rs`.

## Routes

`POST /internal/user-content/command` takes a JSON object with `operation`, `tenant` and these fields. The answer is
`{}` unless another one is given.

| `operation` | Fields | Answer |
|---|---|---|
| `create_tag` | `name` | `{tag_id}` |
| `rename_tag` | `tag_id`, `name` | |
| `merge_tags` | `source_tag_id`, `destination_tag_id` | |
| `delete_tag` | `tag_id` | |
| `tag_analysis`, `untag_analysis` | `tag_id`, `output_id` | |
| `create_collection` | `name` | `{collection_id}` |
| `rename_collection` | `collection_id`, `name` | |
| `delete_collection` | `collection_id` | |
| `add_collection_item` | `collection_id`, `target`, `position` (optional) | `{item: {position, target}}` |
| `move_collection_item` | `collection_id`, `target`, `destination` | |
| `remove_collection_item` | `collection_id`, `target` | |
| `set_read_state` | `output_id`, `read_state` (`read` or `unread`) | `{read_state}` |
| `set_favorite` | `output_id`, `favorite` (a boolean) | `{favorite}` |

`output_id` is the `analysis_id` of search. `target` is `{"Analysis": <analysis_id>}` or
`{"Source": <source revision>}`.

The lists take `tenant` (required), `limit` (1 to 100, default 25) and `offset` (0 or more), and answer
`{items, has_more}`. The items of one collection come with its `name` and `item_count` too, the same as in the list of
collections. An unknown parameter is refused.

| `GET /internal/user-content/…` | An item | Order |
|---|---|---|
| `tags` | `tag_id`, `name`, `item_count` | by lowercase name |
| `collections` | `collection_id`, `name`, `item_count`, `updated_at` (a time as below) | the last changed first |
| `collection`, also with `collection_id` | `position`, `target`, `analysis_id`, `document_id`, `title`, `read_state` | by position |

- `item_count` of a tag is the number of analyses that a [search with the tag](search-documents.md) can return.
- A time is an instant in UTC in the form of the contracts, without a zero at the end of the fraction, such as
  `2026-12-24T10:00:00.12Z`.
- `title` can be null. `analysis_id` and `read_state` are null for an item that names a source revision.

| Status | `error` | When |
|---|---|---|
| 400 | `missing_tenant`, `missing_tenant_or_collection`, `invalid_parameters`, `invalid_json`, `invalid_user_content` | the request is wrong |
| 404 | `user_content_not_found` | the tenant has no such target |
| 409 | `user_content_conflict` | the name is used, or the analysis has 100 tags |
| 500 | `user_content_unavailable` | the database failed |

## State and feedback

- State and feedback apply only to accepted analyses of the tenant. One analysis has at most one state row per
  tenant, and setting the same state again changes nothing.
- Feedback has a closed category (`incorrect`, `missing_context`, `unsupported_claim`, `poor_quality`, `other`)
  and at most 2000 characters of detail.
- `set_read_state` replaces only `read_state`. It keeps the favorite flag and touches no tag, collection,
  highlight, feedback or evidence. It creates the row with the default favorite value when there is none. The
  same call again returns the same state.
- `set_favorite` replaces only `favorite` in the same way, and keeps the read state.

## Highlights

- A highlight is checked against the text of the supplied Document IR block. Offsets count Unicode scalar
  values. An absent block or an offset outside the text is refused, and nothing is stored.
- A heading, a paragraph, a code block and a quote can have a highlight. A list and a table are refused as
  invalid, because they have no single text that an offset could count in.
- Only the anchor is stored, never the text. A highlight never moves to another revision.

## Not offered

There is no collaboration, public link, goal, saved search, import of old user content or highlight
rebasing.
