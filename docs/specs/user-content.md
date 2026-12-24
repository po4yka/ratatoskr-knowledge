# User content

The tags, collections, read state, favorites, highlights and feedback that a user keeps on accepted analyses.
Edge calls these operations for the signed-in owner.

- All user content belongs to one tenant. A target of another tenant gives the same "not found" answer as a
  target that does not exist, and nothing changes.
- No operation changes an analysis or its evidence.

## Tags and collections

- A tag name is trimmed and has at most 128 characters. It is unique in its tenant when lowercase.
- Merging two tags is atomic, and an analysis that had both keeps one tagging.
- Collection items have a stable explicit order. When one item moves, the others keep their relative order.

## State and feedback

- State and feedback apply only to accepted analyses of the tenant. One analysis has at most one state row per
  tenant, and setting the same state again changes nothing.
- Feedback has a closed category (`incorrect`, `missing_context`, `unsupported_claim`, `poor_quality`, `other`)
  and at most 2000 characters of detail.
- `set_read_state` replaces only `read_state`. It keeps the favorite flag and touches no tag, collection,
  highlight, feedback or evidence. It creates the row with the default favorite value when there is none. The
  same call again returns the same state.

## Highlights

- A highlight is checked against the text of the supplied Document IR block. Offsets count Unicode scalar
  values. An absent block or an offset outside the text is refused, and nothing is stored.
- A heading, a paragraph, a code block and a quote can have a highlight. A list and a table are refused as
  invalid, because they have no single text that an offset could count in.
- Only the anchor is stored, never the text. A highlight never moves to another revision.

## Not offered

There is no collaboration, public link, goal, saved search, import of old user content or highlight
rebasing.
