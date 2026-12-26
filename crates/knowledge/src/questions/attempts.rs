//! The recorded model calls of one question.
//!
//! A withdrawal deletes these rows, so a later write of the same call changes nothing. A new call
//! starts only while the question runs.

use sqlx::PgPool;
use uuid::Uuid;

use super::answer::QUESTION_PROMPT_VERSION;
use crate::{PersistenceError, ProviderIdentity};

/// The calls that one question can start, a repair and a repeat included.
pub(super) const CALLS: i16 = 2;

/// The newest call of a question.
#[derive(Debug)]
pub(super) struct Attempt {
    pub(super) ordinal: i16,
    pub(super) outcome: String,
    pub(super) response: Option<Vec<u8>>,
    pub(super) code: Option<String>,
}

type AttemptRow = (i16, String, Option<Vec<u8>>, Option<String>);

pub(super) async fn newest(
    pool: &PgPool,
    question_id: Uuid,
) -> Result<Option<Attempt>, PersistenceError> {
    let row: Option<AttemptRow> = sqlx::query_as(
        "select ordinal, outcome, raw_response, validation_code
         from knowledge.question_attempts where question_id = $1
         order by ordinal desc limit 1",
    )
    .bind(question_id)
    .fetch_optional(pool)
    .await
    .map_err(PersistenceError::Query)?;
    Ok(row.map(|(ordinal, outcome, response, code)| Attempt {
        ordinal,
        outcome,
        response,
        code,
    }))
}

/// Records a call before it is made. It returns false when the question does not run any more.
pub(super) async fn start(
    pool: &PgPool,
    question_id: Uuid,
    ordinal: i16,
    identity: &ProviderIdentity,
) -> Result<bool, PersistenceError> {
    sqlx::query(
        "insert into knowledge.question_attempts
             (question_id, ordinal, prompt_version, provider, model)
         select question_id, $2, $3, $4, $5 from knowledge.questions
         where question_id = $1 and state = 'running' for share",
    )
    .bind(question_id)
    .bind(ordinal)
    .bind(QUESTION_PROMPT_VERSION)
    .bind(&identity.provider)
    .bind(&identity.model)
    .execute(pool)
    .await
    .map(|started| started.rows_affected() == 1)
    .map_err(PersistenceError::Query)
}

/// Stores the response as it came, before anything reads it.
pub(super) async fn store_response(
    pool: &PgPool,
    question_id: Uuid,
    ordinal: i16,
    response: &[u8],
) -> Result<(), PersistenceError> {
    sqlx::query(
        "update knowledge.question_attempts
         set outcome = 'response_received', raw_response = $3
         where question_id = $1 and ordinal = $2",
    )
    .bind(question_id)
    .bind(ordinal)
    .bind(response)
    .execute(pool)
    .await
    .map(drop)
    .map_err(PersistenceError::Query)
}

/// Records how a call or the check of its response ended.
pub(super) async fn settle(
    pool: &PgPool,
    question_id: Uuid,
    ordinal: i16,
    outcome: &Outcome,
) -> Result<(), PersistenceError> {
    let (name, code, class) = match *outcome {
        Outcome::Accepted => ("accepted", None, None),
        Outcome::Invalid(code) => ("invalid", Some(code), None),
        Outcome::Failed(class) => ("failed", None, Some(class)),
    };
    sqlx::query(
        "update knowledge.question_attempts
         set outcome = $3, validation_code = $4, error_class = $5
         where question_id = $1 and ordinal = $2",
    )
    .bind(question_id)
    .bind(ordinal)
    .bind(name)
    .bind(code)
    .bind(class)
    .execute(pool)
    .await
    .map(drop)
    .map_err(PersistenceError::Query)
}

/// The end of one call.
#[derive(Debug)]
pub(super) enum Outcome {
    /// The response is the answer.
    Accepted,
    /// The response breaks the rule with this code.
    Invalid(&'static str),
    /// The provider failed with this class.
    Failed(&'static str),
}
