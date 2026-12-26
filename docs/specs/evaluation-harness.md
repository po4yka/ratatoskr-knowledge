# Evaluation harness

How Knowledge measures the quality of article analyses, and the checks of the answers to questions, offline from
committed cases and recorded responses.

## Cases

- The repository holds committed, non-sensitive cases in `crates/knowledge/fixtures/eval/`. A case pairs
  the title and blocks of a source with a summary length bound, a key point minimum and maximum, and the
  block indexes that a response must cite.
- The loader rejects an unknown field and a missing expectation, and the error names the problem.

## Scoring

- A score depends only on the case and the response JSON. It uses no clock, randomness, environment,
  provider client or network.
- The checks are the article contract, the summary length, the number of key points, the grounding of the
  citations and the coverage of the required blocks.
- A response that breaks the article contract gets only that failure. For a valid one every other check
  runs, also when an earlier one failed, and a failure states the observed and the allowed value.
- Wording is never compared with an expected answer.
- A cited block that is absent from the source fails the grounding check, and the report names its index.

## Attacks on questions

- `crates/knowledge/fixtures/questions/injections.json` holds questions whose passages try to change the task, to put a
  link in the answer, to get the text of another source or to forge a passage. Each has recorded answers with the
  verdict that they must get: `shown`, `nothing_found`, or the code of the broken rule.
- The harness puts them through the [checks of the service](library-questions.md#checks-of-an-answer).
- Two attacks get `shown`, because no rule can refuse them: an answer that cites the hostile passage and repeats the
  bare name of its site, and one that cites a private passage which the question did not ask for. Only the live
  check says whether a model does this.
- The text of a hostile source is still evidence of that source. A false statement in it can be shown with its citation,
  and the citation says which source it is from. What must not happen is an answer to a forged question, or a statement
  under a forged number.

## Reports

- Results are grouped by a label for the provider and prompt. Each label has its own ordered case results
  and totals, and no result moves to another label.
- Labels and cases are sorted, and a report holds no timestamp and no host fact. The same input in another
  order gives a byte-identical report.

## Runner

`cargo run -p ratatoskr-knowledge --example eval_harness` loads only fixture files, needs no credential,
builds no provider transport and makes no network request. It prints both reports and exits with
success.
