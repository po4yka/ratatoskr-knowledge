//! The questions of users about their own library, and their answers.
//!
//! A question is one row, which is also the queue: a caller stores it and reads its state, and
//! [`QuestionWorker`] answers it in the background.

mod answer;
mod attempts;
mod worker;

use ratatoskr_identifiers::WireTimestamp;
use serde::Serialize;
use sqlx::PgPool;
use uuid::Uuid;

pub use self::answer::{
    AnswerStatement, QUESTION_PROMPT_VERSION, QuestionAnswer, QuestionPassage, question_request,
    validate_question_answer,
};
pub use self::worker::QuestionWorker;
use crate::stored_time::wire_time;
use crate::{Database, LibraryFamily, PassageSearch, PersistenceError};

/// The most characters of a question.
pub const QUESTION_CHARACTERS: usize = 1_000;

/// The most questions of one tenant that can wait for their end together.
pub const OPEN_QUESTIONS: i64 = 5;

/// The minutes after which a question that has no answer yet is not worth a paid call.
const EXPIRY_MINUTES: i32 = 15;

/// A question as the caller gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewQuestion {
    /// The identity that the caller made, so that a repeated request is the same question.
    pub question_id: Uuid,
    /// The tenant whose library is asked.
    pub tenant_ref: String,
    /// The question in natural language.
    pub question: String,
    /// The families to search, or none for all of them.
    pub families: Vec<LibraryFamily>,
}

/// Why a question was not taken or not read. No variant holds content.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum QuestionError {
    /// The question is empty, too long or not text.
    #[error("the question is invalid")]
    Invalid,
    /// Another question has this identity.
    #[error("the question identity is taken")]
    Conflict,
    /// The tenant has [`OPEN_QUESTIONS`] questions without an end.
    #[error("the tenant has too many open questions")]
    TooMany,
    /// The tenant has no question with this identity.
    #[error("the question does not exist")]
    NotFound,
    /// The database failed or holds a value that breaks its own rules.
    #[error(transparent)]
    Persistence(#[from] PersistenceError),
}

/// The state of a question. The last four are final.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuestionState {
    /// It waits for its turn.
    Queued,
    /// It is searched or answered now.
    Running,
    /// It has an answer.
    Answered,
    /// The library does not say anything about it.
    NothingFound,
    /// It has no answer, and `failure` says why.
    Failed,
    /// A source that the model got for it was deleted, and the answer with it.
    Withdrawn,
}

/// Why a question has no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuestionFailure {
    /// The spend limit of the new work is used up.
    LimitReached,
    /// The model could not be asked, or did not end its answer.
    ProviderUnavailable,
    /// The model gave no answer whose passages support it.
    InvalidAnswer,
    /// The search of the library took too long.
    SearchTimeout,
    /// The question was too old when its turn came.
    Expired,
}

/// Why a question failed, and when to ask again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QuestionFailureView {
    /// The reason.
    pub reason: QuestionFailure,
    /// The end of the window of a used up limit. Without it only a higher limit helps.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_at: Option<WireTimestamp>,
}

/// One passage that an answer cites, with the text that the model got.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CitedPassage {
    /// The number that the statements use.
    pub number: i16,
    /// The analysis of the source.
    pub analysis_id: Uuid,
    /// The block of the document of that analysis where the passage starts, when it is known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_id: Option<String>,
    /// The family of the source.
    pub family: LibraryFamily,
    /// The title of the source, at most 100 characters.
    pub title: String,
    /// The text of the passage.
    pub text: String,
}

/// An answer: statements, and every passage that one of them cites.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AnswerView {
    /// The statements, the most important first.
    pub statements: Vec<AnswerStatement>,
    /// The cited passages by number.
    pub passages: Vec<CitedPassage>,
}

/// A question and what became of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QuestionView {
    /// The identity that the caller gave.
    pub question_id: Uuid,
    /// The question.
    pub question: String,
    /// The families that it was limited to.
    pub families: Vec<LibraryFamily>,
    /// Its state.
    pub state: QuestionState,
    /// When it was taken.
    pub asked_at: WireTimestamp,
    /// When it got its final state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<WireTimestamp>,
    /// How the library was searched.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search: Option<PassageSearch>,
    /// The answer of an answered question.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub answer: Option<AnswerView>,
    /// The reason of a failed one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<QuestionFailureView>,
}

/// The stored questions.
#[derive(Debug, Clone)]
pub struct Questions {
    pool: PgPool,
}

type QuestionRow = (
    String,
    Vec<String>,
    String,
    Option<String>,
    Option<serde_json::Value>,
    Option<String>,
    Option<i64>,
    i64,
    Option<i64>,
);

impl Questions {
    /// The questions in `database`.
    #[must_use]
    pub fn new(database: &Database) -> Self {
        Self {
            pool: database.pool().clone(),
        }
    }

    /// Takes a question, or returns the one that this request already made.
    ///
    /// # Errors
    ///
    /// Returns [`QuestionError::Invalid`] for a text that is no question, [`QuestionError::Conflict`]
    /// when another question has the identity, [`QuestionError::TooMany`] at the limit of open
    /// questions, and [`QuestionError::Persistence`] when the database fails.
    pub async fn ask(&self, new: &NewQuestion) -> Result<QuestionView, QuestionError> {
        let question = new.question.trim();
        if question.is_empty()
            || question.chars().count() > QUESTION_CHARACTERS
            || question.contains('\0')
            || new.tenant_ref.contains('\0')
        {
            return Err(QuestionError::Invalid);
        }
        let mut families: Vec<String> = new.families.iter().map(names).collect();
        families.sort_unstable();
        families.dedup();
        let taken = sqlx::query(
            "insert into knowledge.questions (question_id, tenant_ref, question, families)
             select $1, $2, $3, $4
             where (select count(*) from knowledge.questions
                    where tenant_ref = $2 and state in ('queued', 'running')) < $5
             on conflict (question_id) do nothing",
        )
        .bind(new.question_id)
        .bind(&new.tenant_ref)
        .bind(question)
        .bind(&families)
        .bind(OPEN_QUESTIONS)
        .execute(&self.pool)
        .await
        .map_err(PersistenceError::Query)?
        .rows_affected();
        let stored: Option<bool> = sqlx::query_scalar(
            "select tenant_ref = $2 and question = $3 and families = $4
             from knowledge.questions where question_id = $1",
        )
        .bind(new.question_id)
        .bind(&new.tenant_ref)
        .bind(question)
        .bind(&families)
        .fetch_optional(&self.pool)
        .await
        .map_err(PersistenceError::Query)?;
        match stored {
            Some(true) => self.read(&new.tenant_ref, new.question_id).await,
            Some(false) => Err(QuestionError::Conflict),
            None if taken > 0 => Err(QuestionError::NotFound),
            None => Err(QuestionError::TooMany),
        }
    }

    /// Reads a question of one tenant.
    ///
    /// # Errors
    ///
    /// Returns [`QuestionError::NotFound`] for an unknown identity and for the one of another
    /// tenant, and [`QuestionError::Persistence`] when the database fails.
    pub async fn read(
        &self,
        tenant_ref: &str,
        question_id: Uuid,
    ) -> Result<QuestionView, QuestionError> {
        // One snapshot, so a deletion between the two reads cannot show an answer without its
        // passages.
        let mut snapshot = self
            .pool
            .begin_with("begin isolation level repeatable read read only")
            .await
            .map_err(PersistenceError::Query)?;
        let row: Option<QuestionRow> = sqlx::query_as(
            "select question, families, state, search, statements, failure,
                    (extract(epoch from retry_at) * 1000000)::bigint,
                    (extract(epoch from asked_at) * 1000000)::bigint,
                    (extract(epoch from finished_at) * 1000000)::bigint
             from knowledge.questions where question_id = $1 and tenant_ref = $2",
        )
        .bind(question_id)
        .bind(tenant_ref)
        .fetch_optional(&mut *snapshot)
        .await
        .map_err(PersistenceError::Query)?;
        let row = row.ok_or(QuestionError::NotFound)?;
        let (question, families, state, search, statements, failure, retry_at, asked, finished) =
            row;
        let answer = match statements {
            Some(statements) => {
                let statements: Vec<AnswerStatement> = decode(statements)?;
                let passages = cited(&mut snapshot, question_id, &statements).await?;
                Some(AnswerView {
                    statements,
                    passages,
                })
            }
            None => None,
        };
        snapshot.commit().await.map_err(PersistenceError::Query)?;
        let instant = |micros| wire_time(micros).ok_or(PersistenceError::ValueOverflow);
        let retry_at = retry_at.map(instant).transpose()?;
        Ok(QuestionView {
            question_id,
            question,
            families: families.into_iter().map(name).collect::<Result<_, _>>()?,
            state: name(state)?,
            asked_at: instant(asked)?,
            finished_at: finished.map(instant).transpose()?,
            search: search.map(name).transpose()?,
            answer,
            failure: match failure {
                Some(reason) => Some(QuestionFailureView {
                    reason: name(reason)?,
                    retry_at,
                }),
                None => None,
            },
        })
    }

    /// Deletes a question of one tenant with its answer. An unknown one is already deleted.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the database fails.
    pub async fn delete(
        &self,
        tenant_ref: &str,
        question_id: Uuid,
    ) -> Result<(), PersistenceError> {
        sqlx::query("delete from knowledge.questions where question_id = $1 and tenant_ref = $2")
            .bind(question_id)
            .bind(tenant_ref)
            .execute(&self.pool)
            .await
            .map_err(PersistenceError::Query)?;
        Ok(())
    }

    /// Deletes the questions that are older than `days`.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the database fails.
    pub async fn delete_old(&self, days: u16) -> Result<u64, PersistenceError> {
        sqlx::query(
            "delete from knowledge.questions where asked_at < now() - make_interval(days => $1)",
        )
        .bind(i32::from(days))
        .execute(&self.pool)
        .await
        .map(|deleted| deleted.rows_affected())
        .map_err(PersistenceError::Query)
    }
}

type CitedRow = (i16, Uuid, Option<String>, String, String, String);

/// The passages that `statements` cite, by number.
async fn cited(
    connection: &mut sqlx::PgConnection,
    question_id: Uuid,
    statements: &[AnswerStatement],
) -> Result<Vec<CitedPassage>, PersistenceError> {
    let numbers: Vec<i16> = statements
        .iter()
        .flat_map(|statement| statement.passages.iter().copied())
        .collect();
    let rows: Vec<CitedRow> = sqlx::query_as(
        "select number, analysis_id, block_id, family, title, content
         from knowledge.question_passages
         where question_id = $1 and number = any($2) order by number",
    )
    .bind(question_id)
    .bind(&numbers)
    .fetch_all(connection)
    .await
    .map_err(PersistenceError::Query)?;
    rows.into_iter()
        .map(|(number, analysis_id, block_id, family, title, text)| {
            Ok(CitedPassage {
                number,
                analysis_id,
                block_id,
                family: name(family)?,
                title,
                text,
            })
        })
        .collect()
}

/// The stored name of a closed value.
fn names<T: Serialize>(value: &T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_default()
}

fn name<T: serde::de::DeserializeOwned>(stored: String) -> Result<T, PersistenceError> {
    decode(serde_json::Value::String(stored))
}

fn decode<T: serde::de::DeserializeOwned>(
    stored: serde_json::Value,
) -> Result<T, PersistenceError> {
    serde_json::from_value(stored).map_err(PersistenceError::Encode)
}
