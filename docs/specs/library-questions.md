# Library questions

How Knowledge finds the passages of a library that can answer a question in natural language. The search of
[entries](search-documents.md) wants every word of a query, so it finds nothing for most sentences.

## Passages

- A passage is a piece of one search entry as the [chunk policy](embedding-search.md#chunks) cuts it, without the
  title. The chunks of an article leave out its first paragraph, so that paragraph is one more passage.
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
- The 6 questions in another language than their source get nothing. They need the ranking by meaning.
