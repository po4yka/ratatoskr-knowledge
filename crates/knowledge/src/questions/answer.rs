//! What the model gets for a question, and the checks of what it returns.

use std::collections::HashSet;

use crate::family_analysis::validate_schema;
use crate::nul_text::holds_nul;
use crate::{AnalysisWork, GenerationRequest, LibraryFamily};

const SYSTEM: &str = include_str!("../../../../prompts/question-answer.v1/system.txt");
const TASK: &str = include_str!("../../../../prompts/question-answer.v1/task.txt");

/// The version of the prompt, the passage rendering and the answer schema.
pub const QUESTION_PROMPT_VERSION: &str = "question_prompt_v1";

/// The words in a row that two texts do not share by chance.
const COPIED_WORDS: usize = 8;

/// The characters of a statement. The provider cuts a longer one there.
const STATEMENT_CHARACTERS: usize = 400;

/// One statement of an answer.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct AnswerStatement {
    /// What the passages say, in the language of the question.
    #[schemars(length(min = 1, max = STATEMENT_CHARACTERS))]
    pub text: String,
    /// The numbers of the passages that say it.
    #[schemars(length(min = 1, max = 4))]
    pub passages: Vec<i16>,
}

/// The answer to one question. Without a statement the passages do not answer it.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct QuestionAnswer {
    /// The statements, the most important first.
    #[schemars(length(max = 6))]
    pub statements: Vec<AnswerStatement>,
}

/// One passage as the model gets it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuestionPassage {
    /// The number that a statement cites.
    pub number: i16,
    /// The family of the source.
    pub family: LibraryFamily,
    /// The title of the source.
    pub title: String,
    /// The day when the source came into the library, as `2026-12-26` in UTC.
    pub date: String,
    /// The text.
    pub text: String,
}

/// Builds the request for one question.
///
/// Each line of the source content is one JSON object, so no text can forge the number of a passage
/// or another question.
///
/// # Errors
///
/// Returns a serialization error if the schema cannot be encoded.
pub fn question_request(
    question: &str,
    passages: &[QuestionPassage],
) -> Result<GenerationRequest, serde_json::Error> {
    let mut lines = vec![serde_json::json!({"question": question}).to_string()];
    lines.extend(passages.iter().map(|passage| {
        serde_json::json!({
            "passage": passage.number,
            "family": passage.family,
            "title": passage.title,
            "date": passage.date,
            "text": passage.text,
        })
        .to_string()
    }));
    Ok(GenerationRequest {
        prompt_version: QUESTION_PROMPT_VERSION.to_owned(),
        system_policy: SYSTEM.to_owned(),
        task_instruction: TASK.to_owned(),
        output_schema: answer_schema()?,
        source_content: lines.join("\n"),
        work: AnalysisWork::Question,
    })
}

fn answer_schema() -> Result<serde_json::Value, serde_json::Error> {
    serde_json::to_value(schemars::schema_for!(QuestionAnswer))
}

/// Checks a response against the passages that the model got.
///
/// # Errors
///
/// Returns the closed code of the rule that the answer breaks: `json_syntax`, `nul_character`,
/// `schema`, `passage` for a number that was not sent or that comes twice, `link` for an address in
/// a statement, `unfinished` for a statement that breaks off, and `uncited` for words that stand only in a passage that the statement does not
/// cite.
pub fn validate_question_answer(
    bytes: &[u8],
    question: &str,
    passages: &[QuestionPassage],
) -> Result<QuestionAnswer, &'static str> {
    let value: serde_json::Value = serde_json::from_slice(bytes).map_err(|_| "json_syntax")?;
    if holds_nul(&value) {
        return Err("nul_character");
    }
    let schema = answer_schema().map_err(|_| "schema")?;
    validate_schema(&value, &schema).map_err(|_| "schema")?;
    let answer: QuestionAnswer = serde_json::from_value(value).map_err(|_| "schema")?;
    for statement in &answer.statements {
        if statement.text.trim().is_empty() {
            return Err("schema");
        }
        let cited: HashSet<i16> = statement.passages.iter().copied().collect();
        let known = passages
            .iter()
            .filter(|passage| cited.contains(&passage.number))
            .count();
        if cited.len() != statement.passages.len() || known != cited.len() {
            return Err("passage");
        }
        if holds_address(&statement.text) {
            return Err("link");
        }
        if breaks_off(&statement.text) {
            return Err("unfinished");
        }
        if copies_uncited(&statement.text, question, passages, &cited) {
            return Err("uncited");
        }
    }
    Ok(answer)
}

/// Whether the text has a link, or a site with a path. A path of a file, such as `docs/guide.md`, is
/// none, and neither is the name of a library such as `node.js/express`.
fn holds_address(text: &str) -> bool {
    let lowercase = text.to_lowercase();
    ["://", "www.", "t.me/", "]("]
        .iter()
        .any(|marker| lowercase.contains(marker))
        || lowercase
            .split(char::is_whitespace)
            .filter_map(|word| word.split_once('/'))
            .filter_map(|(site, _)| site.rsplit_once('.'))
            .any(|(name, zone)| {
                !matches!(zone, "js" | "ts")
                    && name.ends_with(char::is_alphanumeric)
                    && zone.chars().count() > 1
                    && zone.chars().all(char::is_alphabetic)
            })
}

/// Whether the text stops before its end: it announces something that does not come, or it has the
/// full length without the end of a sentence, because the schema cut it. The schema leaves the model
/// no place for a remark, and one inside a statement ends like this.
fn breaks_off(text: &str) -> bool {
    let end = text.trim_end();
    if end.ends_with(['{', '[', '(', ':', ',', ';']) {
        return true;
    }
    text.chars().count() >= STATEMENT_CHARACTERS
        && !end
            .trim_end_matches(['"', '\'', '”', '“', '’', '»', ')', ']'])
            .ends_with(['.', '!', '?', '…'])
}

/// Whether the text repeats a run of words of a passage that it does not cite. A run that a cited
/// passage or the question has as well is no copy.
fn copies_uncited(
    text: &str,
    question: &str,
    passages: &[QuestionPassage],
    cited: &HashSet<i16>,
) -> bool {
    let mut open = runs(text);
    open.retain(|run| !runs(question).contains(run));
    if open.is_empty() {
        return false;
    }
    let (own, others): (Vec<_>, Vec<_>) = passages
        .iter()
        .partition(|passage| cited.contains(&passage.number));
    for passage in own {
        let known = runs(&passage.text);
        open.retain(|run| !known.contains(run));
    }
    others
        .iter()
        .any(|passage| !open.is_disjoint(&runs(&passage.text)))
}

fn runs(text: &str) -> HashSet<String> {
    let words: Vec<String> = text
        .split(|character: char| !character.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_lowercase)
        .collect();
    words
        .windows(COPIED_WORDS)
        .map(|run| run.join(" "))
        .collect()
}
