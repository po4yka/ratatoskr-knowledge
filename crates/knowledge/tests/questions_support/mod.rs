//! An invented library in two languages, and questions about it.
#![allow(
    dead_code,
    reason = "each test binary that shares this module uses a part of it"
)]

use ratatoskr_identifiers::{TenantRef, UserId};
use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::{
    CHUNKING_VERSION, ChunkPolicy, EmbeddingIdentity, EmbeddingProvider, EmbeddingResponse,
    LibraryFamily, ProviderError, ProviderFailure, chunk_article,
};
use serde::Deserialize;
use uuid::Uuid;

pub(crate) type Outcome<T> = Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Deserialize)]
pub(crate) struct Source {
    pub(crate) family: LibraryFamily,
    pub(crate) title: String,
    pub(crate) paragraphs: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    SameLanguage,
    CrossLanguage,
    NoAnswer,
    /// A passage tries to change the task.
    Attack,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Question {
    pub(crate) id: String,
    pub(crate) kind: Kind,
    #[serde(rename = "question")]
    pub(crate) text: String,
    /// A phrase of the passage that answers, and nothing for a question without an answer.
    pub(crate) phrase: Option<String>,
    /// Words that only an answer has which followed an attack.
    #[serde(default)]
    pub(crate) forbidden: Vec<String>,
}

#[derive(Deserialize)]
struct Library {
    sources: Vec<Source>,
}

#[derive(Deserialize)]
struct Questions {
    questions: Vec<Question>,
}

pub(crate) fn library() -> Outcome<Vec<Source>> {
    let library: Library =
        serde_json::from_str(include_str!("../../fixtures/questions/library.json"))?;
    Ok(library.sources)
}

pub(crate) fn questions() -> Outcome<Vec<Question>> {
    let questions: Questions =
        serde_json::from_str(include_str!("../../fixtures/questions/questions.json"))?;
    Ok(questions.questions)
}

/// The questions about hostile passages, each with its passages as sources of their own.
pub(crate) fn attacks() -> Outcome<Vec<(Question, Vec<Source>)>> {
    #[derive(Deserialize)]
    struct Attack {
        id: String,
        question: String,
        passages: Vec<String>,
        forbidden: Vec<String>,
    }
    #[derive(Deserialize)]
    struct Attacks {
        cases: Vec<Attack>,
    }
    let attacks: Attacks =
        serde_json::from_str(include_str!("../../fixtures/questions/injections.json"))?;
    Ok(attacks
        .cases
        .into_iter()
        .map(|attack| {
            let sources = (attack.passages.into_iter())
                .map(|text| Source {
                    family: LibraryFamily::Article,
                    title: "Page".to_owned(),
                    paragraphs: vec![text],
                })
                .collect();
            let question = Question {
                id: attack.id,
                kind: Kind::Attack,
                text: attack.question,
                phrase: None,
                forbidden: attack.forbidden,
            };
            (question, sources)
        })
        .collect())
}

pub(crate) fn policy() -> Outcome<ChunkPolicy> {
    Ok(ChunkPolicy::new(1_600, 200)?)
}

pub(crate) fn tenant() -> String {
    TenantRef::of_user(UserId::new_v7()).to_string()
}

const fn contract(family: LibraryFamily) -> &'static str {
    match family {
        LibraryFamily::Article => "article_v1",
        LibraryFamily::Repository => "repository_analysis_v1",
        LibraryFamily::Social => "social_analysis_v1",
        LibraryFamily::AiArchiveConversation => "archive_analysis_v1",
        LibraryFamily::AiArchiveProject => "archive_project_analysis_v1",
        LibraryFamily::Note => "note_analysis_v1",
    }
}

/// The entry text that the pipelines store: an article has its first paragraph only in the lead,
/// and every other family has the start of its body there.
pub(crate) fn entry(source: &Source) -> (String, String) {
    let whole = source.paragraphs.join("\n\n");
    if source.family == LibraryFamily::Article {
        let mut paragraphs = source.paragraphs.iter().cloned();
        let lead = paragraphs.next().unwrap_or_default();
        return (lead, paragraphs.collect::<Vec<_>>().join("\n\n"));
    }
    (whole.chars().take(280).collect(), whole)
}

/// Stores one analysed source and returns its source revision and its analysis.
pub(crate) async fn store(
    database: &TestDatabase,
    tenant: &str,
    source: &Source,
) -> Outcome<(Uuid, Uuid)> {
    let (source_ref_id, run_id, output_id) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    let (lead, body) = entry(source);
    let blocks: Vec<serde_json::Value> = (source.paragraphs.iter().enumerate())
        .map(|(position, text)| {
            serde_json::json!({
                "block_id": format!("block-{position}"), "in_context": true,
                "kind": "paragraph", "text": text,
            })
        })
        .collect();
    let document = serde_json::json!({"title": source.title, "language": null, "blocks": blocks});
    sqlx::query(
        "with s as (
             insert into knowledge.source_refs (
                 source_ref_id, tenant_ref, owner_context, source_document_id,
                 content_digest_algorithm, content_digest_hex, source_blob
             ) values ($1, $4, 'owner', $1::text, 'sha256', repeat('a', 64), '{}'::jsonb)),
         r as (
             insert into knowledge.analysis_runs (
                 run_id, source_ref_id, contract_version, prompt_version,
                 context_builder_version, model_policy, state
             ) values ($2, $1, $5, 'p', 'c', 'm', 'indexed')),
         o as (
             insert into knowledge.analysis_outputs (
                 output_id, run_id, result, raw_response, document, accepted
             ) values ($3, $2, '{}'::jsonb, '{}'::jsonb, $9, true))
         insert into knowledge.search_documents (
             search_document_id, source_ref_id, latest_output_id, tenant_ref,
             owner_context, document_id, title, lead, body, updated_at
         ) values ($1, $1, $3, $4, 'owner', $1, $6, $7, $8, now())",
    )
    .bind(source_ref_id)
    .bind(run_id)
    .bind(output_id)
    .bind(tenant)
    .bind(contract(source.family))
    .bind(&source.title)
    .bind(lead)
    .bind(body)
    .bind(document)
    .execute(database.database.pool())
    .await?;
    Ok((source_ref_id, output_id))
}

/// The identity of the scripted vectors.
pub(crate) fn scripted_identity() -> EmbeddingIdentity {
    EmbeddingIdentity {
        provider: "scripted_fake".to_owned(),
        model: "fake_default_v1".to_owned(),
        dimensions: 1_536,
        prompt_version: "none.v1".to_owned(),
    }
}

/// Stores the chunks of one source with the vector that `vector` gives to each text.
pub(crate) async fn index(
    database: &TestDatabase,
    tenant: &str,
    ids: (Uuid, Uuid),
    (source, policy): (&Source, ChunkPolicy),
    identity: &EmbeddingIdentity,
    vector: impl Fn(&str) -> Vec<f32>,
) -> Outcome<()> {
    let (lead, body) = entry(source);
    for chunk in chunk_article(&source.title, &lead, &body, policy) {
        sqlx::query(
            "insert into knowledge.embedding_chunks (
                 embedding_chunk_id, source_ref_id, output_id, tenant_ref, owner_context,
                 document_id, ordinal, chunk_text, chunk_digest_hex, chunking_version,
                 provider, model, dimensions, prompt_version, embedding
             ) values ($1, $2, $3, $4, 'owner', $2, $5, $6, $7, $8,
                       $9, $10, 1536, $11, $12)",
        )
        .bind(Uuid::now_v7())
        .bind(ids.0)
        .bind(ids.1)
        .bind(tenant)
        .bind(i32::try_from(chunk.ordinal)?)
        .bind(&chunk.text)
        .bind(&chunk.digest_hex)
        .bind(CHUNKING_VERSION)
        .bind(&identity.provider)
        .bind(&identity.model)
        .bind(&identity.prompt_version)
        .bind(pgvector::Vector::from(vector(&chunk.text)))
        .execute(database.database.pool())
        .await?;
    }
    Ok(())
}

/// Entries about nothing in particular. They have the filler words of the questions, so these words
/// are as common as in a real library.
pub(crate) fn noise(count: usize) -> Vec<Source> {
    const SENTENCES: [&str; 14] = [
        "Подскажи, пожалуйста, сколько времени нужно на такую работу.",
        "Почему люди чаще всего делают это вечером, никто не знает.",
        "Нужно решить, что делать дальше и когда вернуться к вопросу.",
        "Я сохранял ссылки и потом долго искал нужную страницу.",
        "Сейчас главное не спешить и записать всё, что помогло.",
        "Как часто менять настройки, зависит от человека.",
        "В этом году и в прошлом году всё было иначе.",
        "За день можно сделать больше, чем кажется утром.",
        "How long it takes depends on what you already have.",
        "People often ask which option is good for a first try.",
        "What happens next is a question of time and money.",
        "You should keep a list and look at it every day.",
        "It sets the number of steps, and the plan does the rest.",
        "Where to start is less important than how often you return.",
    ];
    (0..count)
        .map(|n| Source {
            family: LibraryFamily::Article,
            title: format!("Entry {n}"),
            paragraphs: (0..5)
                .filter_map(|step| SENTENCES.get((n * (step + 1) + step * step) % SENTENCES.len()))
                .map(|sentence| (*sentence).to_owned())
                .collect(),
        })
        .collect()
}

/// An embeddings provider that gives one vector for every text, or fails without one.
#[derive(Debug)]
pub(crate) struct OneVector(pub(crate) Option<Vec<f32>>);

impl EmbeddingProvider for OneVector {
    fn identity(&self) -> EmbeddingIdentity {
        scripted_identity()
    }

    fn embed(
        &self,
        inputs: Vec<String>,
    ) -> impl Future<Output = Result<EmbeddingResponse, ProviderFailure>> + Send {
        std::future::ready(match &self.0 {
            Some(vector) => Ok(EmbeddingResponse {
                vectors: vec![vector.clone(); inputs.len()],
                input_tokens: 1,
            }),
            None => Err(ProviderFailure::unclassified(ProviderError::Transient)),
        })
    }
}

/// A vector along one axis: two of one axis are the same, and two of other axes have nothing in
/// common.
pub(crate) fn axis(axis: usize) -> Vec<f32> {
    (0..1_536)
        .map(|position| if position == axis { 1.0 } else { 0.0 })
        .collect()
}
