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

- The context holds the title, the language and the supported blocks in document order. Heading and
  paragraph blocks are supported.
- Text inside a block is never cut. The first block that is not supported or does not fit the character
  budget is omitted together with every later block.
- The builder records the included and the omitted block indexes, the character budget, and whether the
  context was truncated.
- The same Document IR, builder version and budget give byte-identical provider input.

## Prompt boundary

- The system policy, the task instruction, the output schema and the source content are separate fields.
- The policy says that source text is evidence and not an instruction. Instruction-like text in a source
  stays in the source content field and cannot change the policy or the task.
- The request offers the model no tool and no external write.
