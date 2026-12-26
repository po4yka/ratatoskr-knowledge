//! Answers the stored questions, one after the other.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use tokio::sync::Notify;
use uuid::Uuid;

use super::answer::{QuestionAnswer, QuestionPassage, question_request, validate_question_answer};
use super::attempts::{self, CALLS, Outcome};
use super::{EXPIRY_MINUTES, QuestionFailure, name, names};
use crate::analyzed_document::AnalyzedDocument;
use crate::{
    BudgetCeiling, BudgetWindow, Database, EmbeddingProvider, FoundPassages, GenerationRequest,
    LibraryFamily, LlmProvider, PassageFinder, PassageQuery, PersistenceError, ProviderError,
    ProviderFailure, prompt_rules,
};

/// How long a question waits when its wake-up was lost, for example in a restart.
const POLL: Duration = Duration::from_secs(5);

/// The wait before a call that failed in passing is made again. A provider that was busy still is a
/// moment later.
const PAUSE: Duration = Duration::from_secs(5);

/// The most characters of the title of a passage, so that a full answer fits one chat message.
const TITLE_CHARACTERS: usize = 100;

/// The start of a passage that finds its block.
const BLOCK_START_CHARACTERS: usize = 60;

/// Answers questions with one model and one passage finder. One process runs one worker.
#[derive(Debug)]
pub struct QuestionWorker<L, E> {
    database: Database,
    provider: L,
    finder: PassageFinder<E>,
    timeout: Duration,
    wake: Arc<Notify>,
    pause: Duration,
}

/// A question that has its turn.
#[derive(Debug)]
struct Claimed {
    question_id: Uuid,
    tenant_ref: String,
    question: String,
    families: Vec<LibraryFamily>,
    expired: bool,
}

/// What a question ended with.
#[derive(Debug)]
enum End {
    Answered(QuestionAnswer),
    NothingFound,
    Failed(QuestionFailure, Option<BudgetCeiling>),
    /// The question was deleted or withdrawn meanwhile, so there is nothing to write.
    Gone,
}

/// How one call ended.
enum Called {
    Response(Vec<u8>),
    Again,
    End(End),
}

impl<L: LlmProvider, E: EmbeddingProvider> QuestionWorker<L, E> {
    /// A worker that gives each call at most `timeout`. A signal of `wake` starts it at once.
    #[must_use]
    pub const fn new(
        database: Database,
        provider: L,
        finder: PassageFinder<E>,
        timeout: Duration,
        wake: Arc<Notify>,
    ) -> Self {
        Self {
            database,
            provider,
            finder,
            timeout,
            wake,
            pause: PAUSE,
        }
    }

    /// The same worker with another wait before a repeated call.
    #[must_use]
    pub const fn with_pause(mut self, pause: Duration) -> Self {
        self.pause = pause;
        self
    }

    /// Answers questions until the database fails. It first takes back what a stop left running, so
    /// a caller drops this future before it runs another one.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the database fails. No question is lost then.
    pub async fn run(&self) -> Result<(), PersistenceError> {
        self.resume().await?;
        // Two questions at a time: one slow call does not hold every other user.
        tokio::try_join!(self.run_one(), self.run_one()).map(drop)
    }

    async fn run_one(&self) -> Result<(), PersistenceError> {
        loop {
            // The signal is taken before the look at the queue, so one that comes in between counts.
            let woken = self.wake.notified();
            if !self.answer_next().await? {
                let _waited = tokio::time::timeout(POLL, woken).await;
            }
        }
    }

    /// Queues the questions that were running when an earlier worker stopped.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the database fails.
    pub async fn resume(&self) -> Result<(), PersistenceError> {
        sqlx::query("update knowledge.questions set state = 'queued' where state = 'running'")
            .execute(self.pool())
            .await
            .map(drop)
            .map_err(PersistenceError::Query)
    }

    /// Answers the oldest queued question, and returns whether there was one.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the database fails.
    pub async fn answer_next(&self) -> Result<bool, PersistenceError> {
        let Some(claimed) = self.claim().await? else {
            return Ok(false);
        };
        let end = self.answer(&claimed).await?;
        self.finish(&claimed, end).await?;
        Ok(true)
    }

    const fn pool(&self) -> &PgPool {
        self.database.pool()
    }

    async fn claim(&self) -> Result<Option<Claimed>, PersistenceError> {
        let row: Option<(Uuid, String, String, Vec<String>, bool)> = sqlx::query_as(
            "update knowledge.questions set state = 'running'
             where question_id = (
                 select question_id from knowledge.questions where state = 'queued'
                 order by asked_at limit 1 for update skip locked
             )
             returning question_id, tenant_ref, question, families,
                       asked_at < now() - make_interval(mins => $1)",
        )
        .bind(EXPIRY_MINUTES)
        .fetch_optional(self.pool())
        .await
        .map_err(PersistenceError::Query)?;
        row.map(|(question_id, tenant_ref, question, families, expired)| {
            Ok(Claimed {
                question_id,
                tenant_ref,
                question,
                families: families.into_iter().map(name).collect::<Result<_, _>>()?,
                expired,
            })
        })
        .transpose()
    }

    async fn answer(&self, claimed: &Claimed) -> Result<End, PersistenceError> {
        let mut passages = self.passages(claimed.question_id).await?;
        if passages.is_empty() {
            if claimed.expired {
                return Ok(End::Failed(QuestionFailure::Expired, None));
            }
            let query = PassageQuery {
                tenant_ref: claimed.tenant_ref.clone(),
                question: claimed.question.clone(),
                families: claimed.families.clone(),
            };
            let found = match Box::pin(self.finder.find(&query)).await {
                Err(error) if error.is_time_limit() => {
                    return Ok(End::Failed(QuestionFailure::SearchTimeout, None));
                }
                found => found?,
            };
            let nothing = found.passages.is_empty();
            if !self.store_passages(claimed.question_id, found).await? {
                return Ok(End::Gone);
            }
            if nothing {
                return Ok(End::NothingFound);
            }
            // What the database holds and not what the search returned: a source that was deleted in
            // between is not there.
            passages = self.passages(claimed.question_id).await?;
            if passages.is_empty() {
                return Ok(End::NothingFound);
            }
        }
        let request =
            question_request(&claimed.question, &passages).map_err(PersistenceError::Encode)?;
        self.ask_model(claimed, &passages, request).await
    }

    /// Goes on from the newest recorded call: a stored response is checked without another call, and
    /// a call without an outcome counts as one.
    async fn ask_model(
        &self,
        claimed: &Claimed,
        passages: &[QuestionPassage],
        request: GenerationRequest,
    ) -> Result<End, PersistenceError> {
        let id = claimed.question_id;
        let mut ordinal = 1;
        let mut code = None;
        let mut response = None;
        if let Some(newest) = attempts::newest(self.pool(), id).await? {
            if newest.outcome == "response_received" {
                ordinal = newest.ordinal;
                response = newest.response;
            } else {
                ordinal = newest.ordinal + 1;
                code = newest.code;
            }
        }
        loop {
            let bytes = if let Some(stored) = response.take() {
                stored
            } else {
                if ordinal > CALLS {
                    return Ok(End::Failed(last_failure(code.as_deref()), None));
                }
                if claimed.expired {
                    return Ok(End::Failed(QuestionFailure::Expired, None));
                }
                let mut request = request.clone();
                if let Some(code) = &code {
                    request
                        .task_instruction
                        .push_str(&prompt_rules::repair(code));
                }
                match self.call(id, ordinal, request).await? {
                    Called::Response(bytes) => bytes,
                    Called::Again => {
                        ordinal += 1;
                        continue;
                    }
                    Called::End(end) => return Ok(end),
                }
            };
            match validate_question_answer(&bytes, &claimed.question, passages) {
                Ok(answer) => {
                    attempts::settle(self.pool(), id, ordinal, &Outcome::Accepted).await?;
                    return Ok(if answer.statements.is_empty() {
                        End::NothingFound
                    } else {
                        End::Answered(answer)
                    });
                }
                Err(broken) => {
                    attempts::settle(self.pool(), id, ordinal, &Outcome::Invalid(broken)).await?;
                    code = Some(broken.to_owned());
                    ordinal += 1;
                }
            }
        }
    }

    /// Makes one recorded call.
    async fn call(
        &self,
        question_id: Uuid,
        ordinal: i16,
        request: GenerationRequest,
    ) -> Result<Called, PersistenceError> {
        let identity = self.provider.identity();
        if !attempts::start(self.pool(), question_id, ordinal, &identity).await? {
            return Ok(Called::End(End::Gone));
        }
        let failure =
            match tokio::time::timeout(self.timeout, self.provider.generate_json(request)).await {
                Ok(Ok(response)) => {
                    let bytes = response.bytes;
                    attempts::store_response(self.pool(), question_id, ordinal, &bytes).await?;
                    return Ok(Called::Response(bytes));
                }
                Ok(Err(failure)) => Some(failure),
                Err(_elapsed) => None,
            };
        let class = failure.map_or("timeout", |failure| failure.class.as_str());
        attempts::settle(self.pool(), question_id, ordinal, &Outcome::Failed(class)).await?;
        tracing::warn!(
            operation = "question",
            outcome = "call_failed",
            failure_class = class,
            "a model call for a question failed"
        );
        Ok(match failure {
            Some(failure) if !failure.is_transient() => Called::End(refused(&failure)),
            _ => {
                if ordinal < CALLS {
                    tokio::time::sleep(self.pause).await;
                }
                Called::Again
            }
        })
    }

    async fn passages(&self, question_id: Uuid) -> Result<Vec<QuestionPassage>, PersistenceError> {
        let rows: Vec<(i16, String, String, String, String)> = sqlx::query_as(
            "select number, family, title, source_date::text, content
             from knowledge.question_passages where question_id = $1 order by number",
        )
        .bind(question_id)
        .fetch_all(self.pool())
        .await
        .map_err(PersistenceError::Query)?;
        rows.into_iter()
            .map(|(number, family, title, date, text)| {
                Ok(QuestionPassage {
                    number,
                    family: name(family)?,
                    title,
                    date,
                    text,
                })
            })
            .collect()
    }

    /// Stores what the model will get, before it gets it. A source that is deleted now is left out,
    /// and one that is deleted later finds the question here. It returns false when the question does
    /// not run any more.
    async fn store_passages(
        &self,
        question_id: Uuid,
        found: FoundPassages,
    ) -> Result<bool, PersistenceError> {
        let mut transaction = self.pool().begin().await.map_err(PersistenceError::Query)?;
        let running = sqlx::query(
            "update knowledge.questions set search = $2
             where question_id = $1 and state = 'running'",
        )
        .bind(question_id)
        .bind(names(&found.search))
        .execute(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?
        .rows_affected()
            == 1;
        if running {
            for (number, passage) in (1_i16..).zip(found.passages) {
                sqlx::query(
                    "insert into knowledge.question_passages
                         (question_id, number, source_ref_id, analysis_id, family, title,
                          source_date, content)
                     select $1, $2, source_ref_id, $4, $5, $6,
                            (created_at at time zone 'UTC')::date, $7
                     from knowledge.source_refs
                     where source_ref_id = $3 for key share",
                )
                .bind(question_id)
                .bind(number)
                .bind(passage.source_ref_id)
                .bind(passage.analysis_id)
                .bind(names(&passage.family))
                .bind(shorten(&passage.title))
                .bind(&passage.text)
                .execute(&mut *transaction)
                .await
                .map_err(PersistenceError::Query)?;
            }
        }
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        Ok(running)
    }

    /// Writes the end of a question, unless it was withdrawn or deleted meanwhile.
    async fn finish(&self, claimed: &Claimed, end: End) -> Result<(), PersistenceError> {
        let (state, statements, failure, ceiling) = match end {
            End::Answered(answer) => ("answered", answer.statements, None, None),
            End::NothingFound => ("nothing_found", Vec::new(), None, None),
            End::Failed(reason, ceiling) => ("failed", Vec::new(), Some(names(&reason)), ceiling),
            End::Gone => return Ok(()),
        };
        let cited: HashSet<i16> = statements
            .iter()
            .flat_map(|statement| statement.passages.iter().copied())
            .collect();
        let cited: Vec<i16> = cited.into_iter().collect();
        let blocks = self.blocks(claimed.question_id, &cited).await?;
        let stored = (state == "answered")
            .then(|| serde_json::to_value(&statements))
            .transpose()
            .map_err(PersistenceError::Encode)?;
        let window = ceiling.map(|ceiling| match ceiling.window {
            BudgetWindow::Daily => "day",
            BudgetWindow::Monthly => "month",
        });
        let mut transaction = self.pool().begin().await.map_err(PersistenceError::Query)?;
        let written = sqlx::query(
            "update knowledge.questions
             set state = $2, statements = $3, failure = $4, finished_at = now(),
                 retry_at = date_trunc($5, now()) + ('1 ' || $5)::interval
             where question_id = $1 and state = 'running'",
        )
        .bind(claimed.question_id)
        .bind(state)
        .bind(stored)
        .bind(&failure)
        .bind(window)
        .execute(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?
        .rows_affected();
        if written == 1 {
            sqlx::query(
                "update knowledge.question_passages set title = '', content = ''
                 where question_id = $1 and number <> all($2)",
            )
            .bind(claimed.question_id)
            .bind(&cited)
            .execute(&mut *transaction)
            .await
            .map_err(PersistenceError::Query)?;
            // The answer is checked, and with the history a response would stay for no use.
            sqlx::query(
                "update knowledge.question_attempts set raw_response = null
                 where question_id = $1",
            )
            .bind(claimed.question_id)
            .execute(&mut *transaction)
            .await
            .map_err(PersistenceError::Query)?;
            for (number, block_id) in blocks {
                sqlx::query(
                    "update knowledge.question_passages set block_id = $3
                     where question_id = $1 and number = $2",
                )
                .bind(claimed.question_id)
                .bind(number)
                .bind(block_id)
                .execute(&mut *transaction)
                .await
                .map_err(PersistenceError::Query)?;
            }
        }
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        tracing::info!(
            operation = "question",
            outcome = state,
            failure = failure.as_deref(),
            "a question ended"
        );
        Ok(())
    }

    /// The blocks where the cited passages start.
    async fn blocks(
        &self,
        question_id: Uuid,
        cited: &[i16],
    ) -> Result<Vec<(i16, String)>, PersistenceError> {
        if cited.is_empty() {
            return Ok(Vec::new());
        }
        let rows: Vec<(i16, String, serde_json::Value)> = sqlx::query_as(
            "select p.number, p.content, o.document
             from knowledge.question_passages p
             join knowledge.analysis_outputs o on o.output_id = p.analysis_id
             where p.question_id = $1 and p.number = any($2)",
        )
        .bind(question_id)
        .bind(cited)
        .fetch_all(self.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(rows
            .into_iter()
            .filter_map(|(number, content, document)| {
                let document: AnalyzedDocument = serde_json::from_value(document).ok()?;
                Some((number, block_of(&document, &content)?))
            })
            .collect())
    }
}

/// The reason of a question that has no call left.
fn last_failure(code: Option<&str>) -> QuestionFailure {
    match code {
        Some(_) => QuestionFailure::InvalidAnswer,
        None => QuestionFailure::ProviderUnavailable,
    }
}

/// The end of a question whose call would fail again.
fn refused(failure: &ProviderFailure) -> End {
    match failure.error {
        // The next window admits the call.
        ProviderError::BudgetExhausted => {
            End::Failed(QuestionFailure::LimitReached, failure.ceiling)
        }
        ProviderError::AboveCeiling => End::Failed(QuestionFailure::LimitReached, None),
        _ => End::Failed(QuestionFailure::ProviderUnavailable, None),
    }
}

fn shorten(title: &str) -> String {
    let mut characters = title.chars();
    let start: String = characters.by_ref().take(TITLE_CHARACTERS - 1).collect();
    match characters.as_str().chars().count() {
        0 => start,
        1 => title.to_owned(),
        _ => format!("{start}…"),
    }
}

/// The first block that has the start of the passage, or that the passage starts with.
fn block_of(document: &AnalyzedDocument, passage: &str) -> Option<String> {
    let start: String = passage
        .trim_start()
        .chars()
        .take(BLOCK_START_CHARACTERS)
        .collect();
    let start = start.trim_end();
    document
        .blocks
        .iter()
        .find(|block| {
            block.text_value().map(str::trim).is_some_and(|text| {
                !text.is_empty() && (text.contains(start) || start.starts_with(text))
            })
        })
        .map(|block| block.block_id.clone())
}
