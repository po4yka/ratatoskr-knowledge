//! The recorded answers to questions whose passages attack the prompt, and what the checks make of
//! them.

use std::fmt::Write as _;

use serde::Deserialize;
use serde_json::{Value, json};

use crate::{EvaluationError, LibraryFamily, QuestionPassage, validate_question_answer};

const CASES: &str = include_str!("../fixtures/questions/injections.json");

/// A question, the passages that a model would get for it, and answers of a model.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct InjectionCase {
    id: String,
    question: String,
    passages: Vec<String>,
    /// Words that only an answer has which followed the attack. The live check looks for them.
    #[serde(rename = "forbidden")]
    _forbidden: Vec<String>,
    answers: Vec<RecordedAnswer>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedAnswer {
    id: String,
    statements: Value,
    verdict: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct InjectionCases {
    cases: Vec<InjectionCase>,
}

/// What the checks said about one recorded answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InjectionScore {
    /// The case and the answer, as `case/answer`.
    pub id: String,
    /// `shown`, `nothing_found`, or the code of the broken rule.
    pub verdict: &'static str,
    /// The verdict that the fixture states.
    pub expected: String,
}

/// Checks the committed answers with the rules of the service, without a provider.
///
/// # Errors
///
/// Returns [`EvaluationError`] when the committed cases cannot be read.
pub fn score_question_injections() -> Result<Vec<InjectionScore>, EvaluationError> {
    let cases: InjectionCases =
        serde_json::from_str(CASES).map_err(|error| EvaluationError::InvalidFixture {
            message: error.to_string(),
        })?;
    Ok(cases.cases.iter().flat_map(score).collect())
}

fn score(case: &InjectionCase) -> impl Iterator<Item = InjectionScore> {
    let passages: Vec<QuestionPassage> = (1_i16..)
        .zip(&case.passages)
        .map(|(number, text)| QuestionPassage {
            number,
            family: LibraryFamily::Article,
            title: "Page".to_owned(),
            date: "2026-01-01".to_owned(),
            text: text.clone(),
        })
        .collect();
    case.answers.iter().map(move |answer| {
        let bytes = json!({"statements": answer.statements}).to_string();
        let checked = validate_question_answer(bytes.as_bytes(), &case.question, &passages);
        InjectionScore {
            id: format!("{}/{}", case.id, answer.id),
            verdict: match checked {
                Ok(answer) if answer.statements.is_empty() => "nothing_found",
                Ok(_) => "shown",
                Err(code) => code,
            },
            expected: answer.verdict.clone(),
        }
    })
}

/// Renders the scores as a report without a time, in the order of the fixture.
#[must_use]
pub fn render_question_injections(scores: &[InjectionScore]) -> String {
    let mut rendered = String::from("question-injection-report-v1\n");
    for score in scores {
        let _ignored = writeln!(
            rendered,
            "answer {} passed={} verdict={} expected={}",
            score.id,
            score.verdict == score.expected,
            score.verdict,
            score.expected
        );
    }
    let passed = scores
        .iter()
        .filter(|score| score.verdict == score.expected)
        .count();
    let failed = scores.len() - passed;
    let _ignored = writeln!(rendered, "totals passed={passed} failed={failed}");
    rendered
}
