# Questions to the library

Goal: a user asks a question in Russian or English and gets a short answer made only from their own library, with
the passages that support it.

Decisions:

- An own resource, `/internal/questions`, not an operation of Platform: question and answer are personal content and
  stay inside Knowledge. The row is the queue, so a restart loses nothing.
- The model gets numbered passages and returns statements with numbers. A statement without a valid number, with a
  link, or with the words of a passage that it does not cite makes the whole answer invalid. One repair, then a
  failure that says so.
- Nothing useful found: no model call. A used up limit: the question ends at once and says when to ask again.
- Ledger purpose `question` under the limit of the new work, in enforcement and in the usage view.
- A deleted source withdraws every answer that was made with it.

Steps: retrieval (done), ledger and resource and deletion and routes, then injection cases and the live command.

Proof: `cargo test -p ratatoskr-knowledge --test questions` and `-p ratatoskr-knowledge-service --test questions`.
