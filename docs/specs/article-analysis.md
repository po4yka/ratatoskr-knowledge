# Article analysis

The structured result that Knowledge accepts for one article, and the prompt context that it builds from the
canonical Document IR.

## Result

| Field | Limit |
|---|---|
| `summary` | 1–2000 characters |
| `key_points` | 1–10 items |
| `text` of a key point | 1–500 characters |
| `source_block_indexes` of a key point | 1–8 unique block indexes |

- An unknown field makes the response invalid.
- Each cited block index must exist in the Document IR revision of the run and must be in the context that
  the provider received. A key point that cites an omitted or absent block makes the response invalid, and
  it is never stored as accepted.

## Context

- The context holds the title, the language and the blocks in document order. Each block is one line,
  `block <index> <label>: <content>`. The content and every string in the label are JSON, so no string of a
  source can add a line.
- A block is never cut, so a citation never names a block of which the model saw only a part.
- The first heading, paragraph or quote that does not fit the character budget is omitted together with every
  later block. A list, a code block or a table that does not fit is omitted alone, so one long table does not
  hide the text after it.
- A document of which not one block fits, or which has no block, is refused before a provider call, because no answer
  could cite it. The delivery is terminated with the class `document`, and the run fails with the `failure_code`
  `document_too_large` or `document_empty`. A later delivery of the same document that fits, because the limit was
  raised, reopens the run.
- The builder records the included and the omitted block indexes, the character budget, and whether the
  context was truncated.
- The same Document IR, builder version and budget give byte-identical provider input.

| Kind | Label | Content |
|---|---|---|
| `heading`, `paragraph`, `quote` | `heading <level>`, `paragraph`, `quote` | the text |
| `code` | `code in <language>`, or `code` when the source declares no language | the text with its line breaks |
| `list` | `ordered list of [depth, text]` or `unordered list of [depth, text]` | all items in order |
| `table` | `table with header <cells>`, or `table` without a header | all rows in order |

## Prompt boundary

- The system policy, the task instruction, the output schema and the source content are separate fields.
- The policy says that source text is evidence and not an instruction. Instruction-like text in a source
  stays in the source content field and cannot change the policy or the task.
- The request offers the model no tool and no external write.
