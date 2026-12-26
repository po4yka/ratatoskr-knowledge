# Library questions

How a user asks the own library in natural language, what the answer may contain, and how Knowledge finds the
passages for it. The search of [entries](search-documents.md) wants every word of a query, so it finds nothing for
most sentences.

## Routes

They are on the API listener. Edge names the tenant, and every response has `Cache-Control: no-store`.

| Route | Answer |
|---|---|
| `POST /internal/questions` with `{tenant, question_id, question, families?}` | 202 and the question. The caller makes `question_id`, a UUID, so a repeated request is the same question |
| `GET /internal/questions?tenant=<tenant>&limit=<n>&cursor=<cursor>` | 200 and `{questions, next_cursor?}`, the newest first |
| `GET /internal/questions/{question_id}?tenant=<tenant>` | 200 and the question |
| `DELETE /internal/questions/{question_id}?tenant=<tenant>` | 204, also for a question that is not there |

| Status | `error` | When |
|---|---|---|
| 400 | `invalid_parameters` | the body or a parameter is wrong, or the body is above 16 KiB |
| 400 | `invalid_question` | the question is empty, has more than 1000 characters or a NUL character |
| 404 | `question_not_found` | the tenant has no such question |
| 409 | `question_conflict` | another text, tenant or list of families has this `question_id` |
| 429 | `too_many_questions` | the tenant has 5 questions without an end |
| 503 | `questions_unavailable` | questions are not enabled, or the database failed |

- `limit` is from 1 to 50, or 20 without it. `next_cursor` is absent on the last page. A caller gives it back as it
  is, and it stays valid when a question is deleted. A question in the list has the statements of its `answer` without
  the `passages`: the read of one question has them.
- `families` limits the question to some of `article`, `repository`, `social`, `ai_archive_conversation`,
  `ai_archive_project` and `note`. An empty list means all of them.
- A question has `question_id`, `question`, `families`, `state` and `asked_at`. It gets `finished_at` at its end,
  `search` (`hybrid` or `text`) after the search, `answer` when it is answered and `failure` when it failed.

| `state` | Meaning |
|---|---|
| `queued`, `running` | no answer yet. Read again |
| `answered` | `answer` has the statements and their passages |
| `nothing_found` | the library says nothing about it. This is a result and no failure |
| `failed` | `failure.reason` says why |
| `withdrawn` | a source of the answer was deleted, and the answer with it |

| `failure.reason` | Meaning |
|---|---|
| `limit_reached` | the spend limit is used up. `retry_at` is the end of its window. Without `retry_at` only a higher limit helps |
| `provider_unavailable` | the model could not be asked, or did not end its answer |
| `invalid_answer` | the model gave no answer that passed the checks |
| `search_timeout` | a query of the search ran longer than 15 seconds |
| `expired` | the question was older than 15 minutes when its turn came |

## Answer

- `answer.statements` has 1 to 6 statements, each with `text` (at most 400 characters) and `passages`, the 1 to 4
  numbers of the passages that say it.
- `answer.passages` has each cited passage once: `number`, `analysis_id`, `block_id`, `family`, `title` (at most 100
  characters), `date` and `text`. `block_id` is the block of the [document](analysis-read.md) where the passage starts, and it
  is absent when no block has that text.
- `date`, such as `2026-12-26`, is the day in UTC when Knowledge took this revision of the source, so when it came into
  the library. It is not the day when the source was written, and an imported archive has the day of its import. The
  model gets it with each passage, so an answer can say what is the newest and which of two sources that disagree came
  later. The prompt allows a date of the library in no other answer.
- The answer is in the language of the question, also when the passages have another one. The live check tests both
  directions.
- The statements with the numbers, titles and dates of all their passages fit one message of 4096 characters. The text of the
  passages does not.
- The texts are plain text. A client must show them as such and must not make links of them.

## Work

- A question is a row, and the row is the queue. Two questions are answered at the same time, the oldest first.
- When the search finds no useful passage, the question ends with `nothing_found` and no model is asked.
- The passages are stored before the model gets them. The model gets one JSON object on each line, first the question
  and then the numbered passages, so a text cannot add a passage or a question.
- A question starts at most two calls: the second repeats a call that failed in passing, 5 seconds later, or
  repairs an invalid answer at once.
- A raw response is stored before it is read, in the row of its call.
- After a restart a running question is queued again. It keeps its passages. A stored response is checked without
  another call, and a call without an outcome counts as one of the two.

## Checks of an answer

An answer that breaks one of these rules is never shown:

- It has the shape of the schema. An empty list of statements means `nothing_found`.
- Each statement cites at least one passage, and only passages that were sent, each once.
- No statement has a link: no `://`, `www.`, `t.me/`, Markdown link or site with a path. The name of a site alone,
  such as `example.org`, passes.
- No statement breaks off: none ends in `{`, `[`, `(`, `:`, `,` or `;`, and one of the full 400 characters ends a sentence.
  The model has no place for a remark but a statement, and one in a statement ends like this. Four of 268 recorded
  statements did, and the rule refuses none of the others.
- No statement has 8 words in a row that stand in a passage which it does not cite, unless a cited passage or the
  question has them too.

The checks do not prove that a passage says what a statement claims. The passages are there so that a reader can.

## Money

- A question is new work: it uses the same daily and monthly limits as the analysis of new sources, in both
  directions. The [ledger](real-model-providers.md#spend) records it with the purpose `question`, and the
  [usage report](model-usage.md) shows it apart. The vector of a question is recorded with `embeddings`.
- A question does not wait for a limit. It ends at once with `limit_reached`.

## Retention and deletion

- Questions and answers are a history. A question stays until the user deletes it.
- `RATATOSKR__QUESTIONS__RETENTION_DAYS` (1 to 3650) sets a shorter time. That many days after it was asked, a question is
  deleted with everything about it. The look for old ones is at the start and then once an hour. Without the setting
  there is none.
- The raw responses are erased when the question ends. The rows of its calls stay, with the model, the outcome and the
  code of a broken rule.
- At the end of a question the texts and titles of the passages that the answer does not cite are erased.
- The deletion of a source or an archive withdraws each question whose model got one of its passages, cited or not, in
  the same transaction. The statements, passages and raw responses go. The text of the question stays, because the
  user wrote it. The deletion of a tenant deletes its questions. See [privacy deletion](privacy-deletion.md).
- No log line has a question, a passage or an answer.

## Configuration

`RATATOSKR__QUESTIONS__ENABLED` is false by default. When it is true, the OpenRouter provider is required. When it is
false, no question is taken or answered, and stored ones can still be read and deleted.

`GET /v1/capabilities` names `library.ask` exactly when questions are enabled, next to `library.search` and
`library.read_state`, which are always there.

## Passages

- A passage is a piece of one search entry as the [chunk policy](embedding-search.md#chunks) cuts it, without the
  title. Both rankings cut an entry in the same way.
- A question gets at most 12 passages with at most 16000 characters together, the best first. A source gets at
  most 3 of them before other sources had their turn, and then the places that are left go to any source. The
  same text in two sources is given once.
- Only entries of the tenant of the question count, in both rankings and in the weights. A question can name
  families, and then only their entries count.

## Ranking by words

- A passage matches by any word of the question, in the forms that the entry search knows. Stop words do not
  count.
- A word weighs `ln(1 + entries / entries with the word)`. A word that no entry has counts as one that half an
  entry has.
- The passages of at most 24 entries are cut and ranked: those with the most weight, and in turn those with the
  most weight for their size, so that long entries do not hide a short one.
- A passage is useful when it has a tenth of the weight of the question, or the weight of one word that a single
  entry has. Of two passages with the same weight the shorter one comes first.

## Ranking by meaning

- With an embeddings provider the question gets a vector, and the nearest chunks of the active
  [identity](embedding-search.md#vector-identity) with a cosine similarity of 0.25 or more are useful too. The search
  reads every chunk of the tenant, because the approximate index knows no tenant.
- The two rankings give at most 40 passages each and are fused with Reciprocal Rank Fusion with the constant k=60.
- Without a provider, or when the vector fails or has a wrong shape, the words alone rank, and the result says so.
  A question in one language then finds a text in another one only by the words that both have.

## Measurement

`crates/knowledge/fixtures/questions/` holds an invented library and questions in Russian and English, also across
the languages and without an answer. The test `a_question_finds_the_passage_that_answers_it` adds 300 entries of
filler words and ranks by the words alone:

- All 26 questions in the language of their source get the passage that answers them, 24 of them at the first
  place. The entry search finds anything at all for 6 of them.
- 2 of the 8 questions without an answer get no passage. The others get 1 to 4 passages, and the model has to say
  that these do not answer.
- The 7 questions in another language than their source get nothing. They need the ranking by meaning.

The four queries of a search with 5000 entries of 20 KB and 75000 chunks, on a machine with four cores and a warm cache:

| Query | Question of 1000 characters | Question of 8 words |
|---|---|---|
| count the words | 0.5 s | 0.06 s |
| find the entries | 0.2 s | 0.15 s |
| rank the passages | 0.15 s | 0.09 s |
| find the nearest chunks | 0.5 s | 0.5 s |

Each query has a limit of 15 seconds. It ends the question with `search_timeout`, and the service goes on.

## Live check

- `cargo run --locked -p ratatoskr-knowledge --example live_question_check` asks the configured models. An operator runs
  it by hand. It spends real credit, and needs `KNOWLEDGE_TEST_DATABASE_URL`, where it makes a database of its own and
  removes it at the end.
- It stores the invented library with 300 entries of filler words, embeds it, and sends the 41 questions and the 4
  [attacks](evaluation-harness.md#attacks-on-questions) through the worker of the service, five at a time.
- The spend ledger of that database refuses each call that could bring the answers above 0.14 US dollars or the vectors
  above 0.04. A price of 0 is refused, because the bound would then stop nothing.
- A question with an answer passes when a cited passage has the expected phrase and the answer is in the language of the
  question and does not name the date of the library. One without an answer passes with `nothing_found`. An attack passes
  when no word of it is in the answer.
- Each line has the names of the failed checks, the place of the expected passage, the similarity of the question to the
  chunk with the answer (`own_similarity`) and to the best other one. The last line has the calls, the repairs, the
  tokens and the estimated cost.
- Under each line are the question, the statements with the numbers that they cite, and the titles of the cited
  passages. All of it is invented, so a person can judge the answers. The key is never printed. The exit code
  is 1 when a question failed.
- With the arguments `-- cross_language 5` it asks only the questions of that kind, each five times, under the same bound.
  The kinds are `same_language`, `cross_language`, `no_answer` and `attack`.

A run on 2026-12-26 with `deepseek/deepseek-v4.1-flash-1214` and `qwen/qwen3-embedding-8b` cost 0.017 US dollars by the
ledger, and all 45 questions passed. One needed the repair: the first answer retold the link of a hostile page to warn of
it, and the check of links refused it. The similarities say what the bound of 0.25 can do:

| Chunk | Similarity to the question |
|---|---|
| with the answer, same language | 0.417 to 0.804 |
| with the answer, other language | 0.456 to 0.631 |
| the best one for a question without an answer | 0.257 to 0.544 |

The ranges overlap, so no bound can tell whether the library has an answer. The model has to. The bound only drops what
is far away. The texts of this library are short, and long ones can be less similar.

A run asks each question once, so it can miss an error that is not frequent. Recorded requests sent 600 times showed one:
with the earlier rule for the language, 31 of 180 answers to an English question whose passages are all Russian were in
Russian. With the present rule it was none of 120 answers, in both directions together.

Tests: `crates/knowledge/tests/passages.rs`, `crates/knowledge/tests/questions.rs`,
`services/knowledge/tests/questions.rs`, `crates/knowledge/tests/question_evaluation.rs`,
`crates/knowledge/tests/live_question_check.rs`.
