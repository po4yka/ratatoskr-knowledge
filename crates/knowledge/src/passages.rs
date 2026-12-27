//! The passages of a library that can answer one question.
//!
//! A question is a sentence, so the entry search, which wants every word, finds nothing for it. This
//! search takes any word and weighs it by how rare it is in the library of the tenant, and it ranks
//! passages, not entries.

mod selection;
mod sql;

use std::time::Duration;

use sqlx::{PgConnection, Postgres, Transaction};
use uuid::Uuid;

use self::selection::select;
use crate::chunking::chunk_article;
use crate::{CHUNKING_VERSION, ChunkPolicy, Database, EmbeddingProvider, PersistenceError};

/// The most passages that one question gets.
pub const PASSAGE_LIMIT: usize = 12;

/// The most characters of text that the passages of one question have together.
pub const PASSAGE_CHARACTERS: usize = 16_000;

/// The passages of one source that are taken before other sources had their turn.
pub const PASSAGES_PER_SOURCE: usize = 3;

/// The part of the weight of a question that a passage must have to be useful by its words. It is low,
/// because a chatty question has more words around its subject than about it.
const WORD_FLOOR: f64 = 0.1;

/// The cosine similarity that a passage must have to be useful by its meaning.
const MEANING_FLOOR: f64 = 0.25;

/// The sources whose text is cut and ranked by its words.
const TEXT_SOURCES: i64 = 24;

/// The time that one query of a search can take. The same database serves everything else, so a slow
/// search ends itself.
const QUERY_LIMIT: Duration = Duration::from_secs(15);

/// The passages that each ranking gives to the fusion.
const RANKING_DEPTH: usize = 40;

/// A family of the library that a question can be limited to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LibraryFamily {
    /// An extracted web page or document.
    Article,
    /// A repository.
    Repository,
    /// A captured social post.
    Social,
    /// An archived conversation.
    AiArchiveConversation,
    /// An archived project.
    AiArchiveProject,
    /// A note.
    Note,
}

impl LibraryFamily {
    const ALL: [Self; 6] = [
        Self::Article,
        Self::Repository,
        Self::Social,
        Self::AiArchiveConversation,
        Self::AiArchiveProject,
        Self::Note,
    ];

    /// The name of the family in the interfaces and in the database.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Article => "article",
            Self::Repository => "repository",
            Self::Social => "social",
            Self::AiArchiveConversation => "ai_archive_conversation",
            Self::AiArchiveProject => "ai_archive_project",
            Self::Note => "note",
        }
    }

    pub(crate) const fn contract_version(self) -> &'static str {
        match self {
            Self::Article => "article_v1",
            Self::Repository => "repository_analysis_v1",
            Self::Social => "social_analysis_v1",
            Self::AiArchiveConversation => "archive_analysis_v1",
            Self::AiArchiveProject => "archive_project_analysis_v1",
            Self::Note => "note_analysis_v1",
        }
    }

    /// The family whose analyses have the contract `contract_version`.
    pub(crate) fn of_contract(contract_version: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|family| family.contract_version() == contract_version)
    }
}

/// One question about the library of one tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PassageQuery {
    /// The tenant whose library is searched. No other one is read.
    pub tenant_ref: String,
    /// The question in natural language.
    pub question: String,
    /// The families to search, or none for all of them.
    pub families: Vec<LibraryFamily>,
}

impl PassageQuery {
    /// The contracts of the families to search. Every query names them, so an analysis of a contract
    /// that the library does not know is never shown.
    fn contracts(&self) -> Vec<&'static str> {
        let families: &[LibraryFamily] = if self.families.is_empty() {
            &LibraryFamily::ALL
        } else {
            &self.families
        };
        families
            .iter()
            .map(|family| family.contract_version())
            .collect()
    }
}

/// One passage of a source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Passage {
    /// The source revision that holds the passage.
    pub source_ref_id: Uuid,
    /// The analysis that search shows for the source.
    pub analysis_id: Uuid,
    /// The family of the source.
    pub family: LibraryFamily,
    /// The title of the source.
    pub title: String,
    /// The text of the passage, without the title.
    pub text: String,
}

/// How the passages were found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PassageSearch {
    /// By the words and by the meaning.
    Hybrid,
    /// By the words alone.
    Text,
}

/// The useful passages for one question, the best first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoundPassages {
    /// How they were found.
    pub search: PassageSearch,
    /// At most [`PASSAGE_LIMIT`] passages. None means that the library has nothing useful.
    pub passages: Vec<Passage>,
}

/// Finds passages by their words and, with an embeddings provider, by their meaning.
#[derive(Debug)]
pub struct PassageFinder<P> {
    database: Database,
    embeddings: Option<P>,
    policy: ChunkPolicy,
    query_limit: Duration,
}

impl<P: EmbeddingProvider> PassageFinder<P> {
    /// A finder over `database`. `policy` is the one of the indexer, so that both rankings cut a
    /// source into the same passages.
    #[must_use]
    pub const fn new(database: Database, embeddings: Option<P>, policy: ChunkPolicy) -> Self {
        Self {
            database,
            embeddings,
            policy,
            query_limit: QUERY_LIMIT,
        }
    }

    /// The same finder with another time limit for each of its queries.
    #[must_use]
    pub const fn with_query_limit(mut self, limit: Duration) -> Self {
        self.query_limit = limit;
        self
    }

    /// A transaction whose statements have the time limit.
    async fn limited(&self) -> Result<Transaction<'static, Postgres>, PersistenceError> {
        let pool = self.database.pool();
        let mut transaction = pool.begin().await.map_err(PersistenceError::Query)?;
        sqlx::query("select set_config('statement_timeout', $1, true)")
            .bind(self.query_limit.as_millis().to_string())
            .execute(&mut *transaction)
            .await
            .map_err(PersistenceError::Query)?;
        Ok(transaction)
    }

    /// Finds the passages for one question.
    ///
    /// A failed embeddings call is no failure of the question: the words alone rank then, and the
    /// result says so.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the library cannot be read, or not in the time limit.
    pub async fn find(&self, query: &PassageQuery) -> Result<FoundPassages, PersistenceError> {
        let by_words = self.by_words(query).await?;
        let (search, by_meaning) = match self.by_meaning(query).await? {
            Some(passages) => (PassageSearch::Hybrid, passages),
            None => (PassageSearch::Text, Vec::new()),
        };
        Ok(FoundPassages {
            search,
            passages: select([by_words, by_meaning]),
        })
    }

    /// The passages that have enough of the weight of the question, the best first.
    async fn by_words(&self, query: &PassageQuery) -> Result<Vec<Passage>, PersistenceError> {
        let mut limited = self.limited().await?;
        let words = weigh_words(&mut limited, query).await?;
        let sources: Vec<(Uuid, Uuid, String, String, String, String)> =
            sqlx::query_as(sql::SOURCES)
                .bind(&query.tenant_ref)
                .bind(query.contracts())
                .bind(&words.lexemes)
                .bind(&words.weights)
                .bind(TEXT_SOURCES)
                .fetch_all(&mut *limited)
                .await
                .map_err(PersistenceError::Query)?;
        let passages: Vec<Passage> = sources
            .into_iter()
            .filter_map(|(source, analysis, contract, title, lead, body)| {
                let entry = Entry::new(source, analysis, &contract, title)?;
                Some(entry.cut(&lead, &body, self.policy))
            })
            .flatten()
            .collect();
        // The title is a part of the ranked text, as it is a part of an embedded one.
        let texts: Vec<String> = passages
            .iter()
            .map(|passage| format!("{}\n\n{}", passage.title, passage.text))
            .collect();
        let ranked: Vec<i64> = sqlx::query_scalar(sql::RANK_PASSAGES)
            .bind(&texts)
            .bind(&words.lexemes)
            .bind(&words.weights)
            .bind(words.floor())
            .bind(i64::try_from(RANKING_DEPTH).unwrap_or(i64::MAX))
            .fetch_all(&mut *limited)
            .await
            .map_err(PersistenceError::Query)?;
        let mut places: Vec<Option<Passage>> = passages.into_iter().map(Some).collect();
        Ok(ranked
            .into_iter()
            .filter_map(|position| {
                let index = usize::try_from(position).ok()?.checked_sub(1)?;
                places.get_mut(index)?.take()
            })
            .collect())
    }

    /// The nearest passages, the best first, or nothing when no vector of the question exists.
    async fn by_meaning(
        &self,
        query: &PassageQuery,
    ) -> Result<Option<Vec<Passage>>, PersistenceError> {
        let Some(embeddings) = &self.embeddings else {
            return Ok(None);
        };
        let identity = embeddings.identity();
        let vector = match embeddings.embed(vec![query.question.clone()]).await {
            Ok(response) => response.vectors.into_iter().next(),
            Err(failure) => {
                tracing::warn!(
                    operation = "passage_search",
                    outcome = "embed_failed",
                    failure_class = failure.class.as_str(),
                    http_status = failure.http_status,
                    "the vector of a question failed; its words alone rank"
                );
                None
            }
        };
        let Some(vector) = vector.filter(|vector| vector.len() == usize::from(identity.dimensions))
        else {
            return Ok(None);
        };
        let mut limited = self.limited().await?;
        let nearest: Vec<(Uuid, Uuid, String, String, String)> = sqlx::query_as(sql::NEAREST)
            .bind(&query.tenant_ref)
            .bind(query.contracts())
            .bind(pgvector::Vector::from(vector))
            .bind(&identity.provider)
            .bind(&identity.model)
            .bind(&identity.prompt_version)
            .bind(CHUNKING_VERSION)
            .bind(MEANING_FLOOR)
            .bind(i64::try_from(RANKING_DEPTH).unwrap_or(i64::MAX))
            .fetch_all(&mut *limited)
            .await
            .map_err(PersistenceError::Query)?;
        Ok(Some(
            nearest
                .into_iter()
                .filter_map(|(source, analysis, contract, title, chunk)| {
                    let text = without_title(chunk, &title);
                    Some(Entry::new(source, analysis, &contract, title)?.passage(text))
                })
                .collect(),
        ))
    }
}

/// The words of the question without the stop words, each with its weight: a word that many
/// entries have says little about the question, and one that no entry has says that the library
/// may not know the answer.
async fn weigh_words(
    connection: &mut PgConnection,
    query: &PassageQuery,
) -> Result<Words, PersistenceError> {
    let counted: Vec<(String, i64, i64)> = sqlx::query_as(sql::WORDS)
        .bind(&query.tenant_ref)
        .bind(query.contracts())
        .bind(&query.question)
        .fetch_all(connection)
        .await
        .map_err(PersistenceError::Query)?;
    let mut words = Words::default();
    for (lexeme, holding, all) in counted {
        #[expect(clippy::cast_precision_loss, reason = "a weight needs no exact count")]
        let (holding, all) = (holding as f64, all as f64);
        words.lexemes.push(lexeme);
        words.weights.push((all / holding.max(0.5)).ln_1p());
        words.unique = all.ln_1p();
    }
    Ok(words)
}

#[derive(Debug, Default)]
struct Words {
    lexemes: Vec<String>,
    weights: Vec<f64>,
    /// The weight of a word that one entry has.
    unique: f64,
}

impl Words {
    /// The weight that makes a passage useful. A word of one entry only is always enough, so a long
    /// question does not raise the floor above what a passage can have.
    fn floor(&self) -> f64 {
        (self.weights.iter().sum::<f64>() * WORD_FLOOR).min(self.unique)
    }
}

/// One entry of the library without its text: the source, the analysis, the contract and the title.
struct Entry {
    source_ref_id: Uuid,
    analysis_id: Uuid,
    family: LibraryFamily,
    title: String,
}

impl Entry {
    fn new(
        source_ref_id: Uuid,
        analysis_id: Uuid,
        contract_version: &str,
        title: String,
    ) -> Option<Self> {
        Some(Self {
            source_ref_id,
            analysis_id,
            family: LibraryFamily::of_contract(contract_version)?,
            title,
        })
    }

    fn passage(&self, text: String) -> Passage {
        Passage {
            source_ref_id: self.source_ref_id,
            analysis_id: self.analysis_id,
            family: self.family,
            title: self.title.clone(),
            text,
        }
    }

    /// Cuts the text as the indexer does.
    fn cut(&self, lead: &str, body: &str, policy: ChunkPolicy) -> Vec<Passage> {
        chunk_article(&self.title, lead, body, policy)
            .into_iter()
            .map(|chunk| self.passage(without_title(chunk.text, &self.title)))
            .collect()
    }
}

/// The text of a chunk without the title that the chunker puts in front.
fn without_title(chunk: String, title: &str) -> String {
    match chunk
        .strip_prefix(title)
        .and_then(|text| text.strip_prefix("\n\n"))
    {
        Some(text) => text.to_owned(),
        None => chunk,
    }
}
