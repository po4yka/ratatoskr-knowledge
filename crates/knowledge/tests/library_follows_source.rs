//! The tags, the favorite and the collection places follow a source to its newest analysis.

use std::time::Duration;

use ratatoskr_github_contracts::{ReadmeRevision, RepositoryAnalysisRequested};
use ratatoskr_identifiers::{BlobRef, TenantRef};
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    BlobStore, CollectionTarget, EventCause, FamilyPipeline, FamilyPipelineError, FeedbackCategory,
    NoteRevision, ProviderResponse, ProviderUsage, ReadState, RepositoryReadmeError,
    RepositoryReadmeResolver, ScriptedProvider, SearchQuery, SearchResult, UserContentPage,
    add_collection_item, create_collection, create_tag, list_collection_items, record_feedback,
    search_page, set_favorite, set_read_state, tag_analysis, tag_name,
};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
const README: &[u8] = b"# Tool\n\nIt parses logs.";

struct Library {
    database: TestDatabase,
    root: TemporaryBlobRoot,
}

/// What the user keeps on one analysis: tags, favorite, places in collections, feedback.
type Kept = (i64, bool, Vec<i32>, i64);

struct Readme;

impl RepositoryReadmeResolver for Readme {
    fn read_readme<'a>(
        &'a self,
        _reference: &'a BlobRef,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<u8>, RepositoryReadmeError>> + Send + 'a>,
    > {
        Box::pin(async { Ok(README.to_vec()) })
    }
}

/// A request for one repository. `request` orders the requests as the Catalog created them.
fn repository(request: u32, readme: bool) -> TestResult<RepositoryAnalysisRequested> {
    let readme = if readme {
        json!({"state": "present", "content_ref": {
            "owner_service": "ratatoskr-github",
            "digest": {"algorithm": "sha256", "hex": hex::encode(Sha256::digest(README))},
            "media_type": "text/markdown",
            "length_bytes": README.len(),
        }})
    } else {
        json!({"state": "absent", "reason": "not_found"})
    };
    let digest =
        |text: String| json!({"algorithm": "sha256", "hex": hex::encode(Sha256::digest(text))});
    Ok(serde_json::from_value(json!({
        "request_id": format!("018f0000-000{request}-7000-8000-000000000301"),
        "owner": OWNER,
        "repository_id": "018f0000-0000-7000-8000-000000000302",
        "github_repository_numeric_id": 42,
        "source_revision": {
            "attributes_digest": digest(format!("attributes {request}")),
            "readme": readme,
        },
        "repository_attributes": {
            "repository_full_name": "octocat/tool",
            "description": format!("Revision {request}."),
        },
        "requested_contract": "repository_analysis",
        "idempotency_key": digest(format!("key {request}")),
    }))?)
}

fn answer(value: &serde_json::Value) -> ProviderResponse {
    ProviderResponse {
        bytes: value.to_string().into_bytes(),
        request_id: Some("scripted".to_owned()),
        usage: ProviderUsage {
            input_tokens: 20,
            output_tokens: 10,
        },
    }
}

impl Library {
    async fn create() -> TestResult<Self> {
        Ok(Self {
            database: TestDatabase::create().await?,
            root: TemporaryBlobRoot::create().await?,
        })
    }

    fn pool(&self) -> &sqlx::PgPool {
        self.database.database.pool()
    }

    async fn analyse_note(&self, file: Uuid, text: &str) -> TestResult {
        let provider = ScriptedProvider::new([Ok(answer(&json!({
            "summary": "A note.", "topics": [], "evidence_excerpt": text,
        })))]);
        let blobs = BlobStore::new(self.root.path(), 65_536);
        FamilyPipeline::new(
            &self.database.database,
            &provider,
            &blobs,
            Duration::from_secs(5),
        )
        .execute_note(&NoteRevision {
            tenant: TenantRef::parse(OWNER)?,
            file_id: file,
            path: "Garden.md".to_owned(),
            blob: serde_json::from_value(json!({
                "owner_service": "ratatoskr-notes",
                "digest": {"algorithm": "sha256", "hex": hex::encode(Sha256::digest(text))},
                "media_type": "text/markdown",
                "length_bytes": text.len(),
            }))?,
            text: text.to_owned(),
        })
        .await?;
        Ok(())
    }

    async fn analyse_repository(
        &self,
        request: &RepositoryAnalysisRequested,
        valid: bool,
    ) -> TestResult<Result<(), FamilyPipelineError>> {
        let evidence = if matches!(
            request.source_revision.readme,
            ReadmeRevision::Present { .. }
        ) {
            "present"
        } else {
            "absent"
        };
        let value = json!({
            "summary": "A tool.",
            "topics": [],
            "evidence_excerpt": if valid { "octocat/tool" } else { "nothing of this" },
            "readme_evidence": evidence,
        });
        let provider =
            ScriptedProvider::new(std::array::from_fn::<_, 4, _>(|_| Ok(answer(&value))));
        let blobs = BlobStore::new(self.root.path(), 65_536);
        Ok(FamilyPipeline::new(
            &self.database.database,
            &provider,
            &blobs,
            Duration::from_secs(5),
        )
        .execute_repository(
            request,
            &EventCause {
                event_id: Uuid::now_v7(),
                correlation_id: "operation:018f0000-0000-7000-8000-000000000a03".parse()?,
            },
            &Readme,
        )
        .await
        .map(|_| ()))
    }

    /// The entries that search shows for one document.
    async fn shown(&self, document: Uuid) -> TestResult<Vec<SearchResult>> {
        let mut hits = search_page(self.pool(), &SearchQuery::new(OWNER, "", 50, 0)?)
            .await?
            .results;
        hits.retain(|hit| hit.document_id == document);
        Ok(hits)
    }

    /// The one analysis that search shows for one document.
    async fn only(&self, document: Uuid) -> TestResult<Uuid> {
        match self.shown(document).await?.as_slice() {
            [hit] => Ok(hit.analysis_id),
            hits => Err(format!("{} entries instead of one", hits.len()).into()),
        }
    }

    async fn kept(&self, output: Uuid) -> TestResult<Kept> {
        Ok(sqlx::query_as(
            "select (select count(*) from knowledge.analysis_taggings where output_id = $1),
                    exists (select 1 from knowledge.analysis_user_states
                            where output_id = $1 and favorite),
                    array(select position from knowledge.collection_items where output_id = $1
                          order by position),
                    (select count(*) from knowledge.analysis_feedback where output_id = $1)",
        )
        .bind(output)
        .fetch_one(self.pool())
        .await?)
    }

    async fn tag(&self, name: &str) -> TestResult<Uuid> {
        Ok(create_tag(self.pool(), OWNER, tag_name(name)?).await?)
    }

    async fn collect(&self, outputs: &[Uuid]) -> TestResult<Uuid> {
        let collection = create_collection(self.pool(), OWNER, &Uuid::now_v7().to_string()).await?;
        for output in outputs {
            let target = CollectionTarget::Analysis(*output);
            add_collection_item(self.pool(), OWNER, collection, target, None).await?;
        }
        Ok(collection)
    }

    async fn order(&self, collection: Uuid) -> TestResult<Vec<Option<Uuid>>> {
        let page = UserContentPage::new(100, 0)?;
        let list = list_collection_items(self.pool(), OWNER, collection, page).await?;
        Ok(list
            .items
            .into_iter()
            .map(|item| item.analysis_id)
            .collect())
    }
}

fn repository_document() -> TestResult<Uuid> {
    Ok("018f0000-0000-7000-8000-000000000302".parse()?)
}

#[tokio::test]
async fn an_edited_note_keeps_its_tag_favorite_and_place() -> TestResult {
    let library = Library::create().await?;
    let pool = library.pool();
    let [before, file, after] = std::array::from_fn(|_| Uuid::now_v7());
    library.analyse_note(before, "Before.").await?;
    library.analyse_note(file, "The first text.").await?;
    library.analyse_note(after, "After.").await?;
    let first = library.only(file).await?;
    let neighbours = (library.only(before).await?, library.only(after).await?);
    let collection = library
        .collect(&[neighbours.0, first, neighbours.1])
        .await?;
    tag_analysis(pool, OWNER, library.tag("garden").await?, first).await?;
    set_favorite(pool, OWNER, first, true).await?;
    set_read_state(pool, OWNER, first, ReadState::Read).await?;
    record_feedback(pool, OWNER, first, FeedbackCategory::Other, None).await?;

    library.analyse_note(file, "The second text.").await?;
    let second = library.only(file).await?;
    assert_ne!(second, first);
    assert_eq!(library.kept(second).await?, (1, true, vec![1], 0));
    assert_eq!(library.kept(first).await?, (0, false, Vec::new(), 1));
    assert_eq!(
        library.order(collection).await?,
        [Some(neighbours.0), Some(second), Some(neighbours.1)]
    );
    assert_eq!(
        library.shown(file).await?[0].read_state,
        ReadState::Unread,
        "the new text is unread"
    );

    // The note gets its first text again: the stored analysis is shown, without a new call.
    library.analyse_note(file, "The first text.").await?;
    assert_eq!(library.only(file).await?, first);
    assert_eq!(library.kept(first).await?, (1, true, vec![1], 1));
    assert_eq!(library.kept(second).await?, (0, false, Vec::new(), 0));
    library.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_repository_is_shown_once_and_keeps_its_place_without_a_readme() -> TestResult {
    let library = Library::create().await?;
    let pool = library.pool();
    let document = repository_document()?;
    library
        .analyse_repository(&repository(1, true)?, true)
        .await??;
    let first = library.only(document).await?;
    tag_analysis(pool, OWNER, library.tag("tool").await?, first).await?;
    set_favorite(pool, OWNER, first, true).await?;
    let collection = library.collect(&[first]).await?;

    assert!(
        library
            .analyse_repository(&repository(2, true)?, false)
            .await?
            .is_err()
    );
    assert_eq!(
        library.only(document).await?,
        first,
        "no newer output exists"
    );
    assert_eq!(library.kept(first).await?, (1, true, vec![0], 0));

    library
        .analyse_repository(&repository(3, false)?, true)
        .await??;
    let third = library.only(document).await?;
    assert_ne!(third, first);
    assert_eq!(library.kept(third).await?, (1, true, vec![0], 0));
    assert_eq!(library.kept(first).await?, (0, false, Vec::new(), 0));
    assert_eq!(library.order(collection).await?, [Some(third)]);
    library.database.cleanup().await?;
    Ok(())
}

/// The Catalog sends a new request when a repository gets an earlier revision again.
#[tokio::test]
async fn a_repository_that_returns_to_a_revision_shows_its_first_analysis_again() -> TestResult {
    for readme in [true, false] {
        let library = Library::create().await?;
        let document = repository_document()?;
        let a = repository(1, readme)?;
        library.analyse_repository(&a, true).await??;
        let first = library.only(document).await?;
        library
            .analyse_repository(&repository(2, true)?, true)
            .await??;
        let second = library.only(document).await?;
        assert_ne!(second, first);
        set_favorite(library.pool(), OWNER, second, true).await?;

        let mut again = repository(3, readme)?;
        again.source_revision = a.source_revision;
        again.repository_attributes = a.repository_attributes;
        library.analyse_repository(&again, true).await??;
        assert_eq!(library.only(document).await?, first, "B is gone");
        assert!(library.kept(first).await?.1, "the favorite follows");
        let calls: i64 = sqlx::query_scalar("select count(*) from knowledge.analysis_attempts")
            .fetch_one(library.pool())
            .await?;
        assert_eq!(calls, 2, "the return to A makes no call");
        let open: i64 = sqlx::query_scalar(
            "select count(*) from knowledge.repository_analysis_requests
             where state <> 'completed'",
        )
        .fetch_one(library.pool())
        .await?;
        assert_eq!(open, 0, "each request has its terminal fact");
        library.database.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn an_older_request_that_finishes_late_takes_nothing() -> TestResult {
    let library = Library::create().await?;
    let pool = library.pool();
    let document = repository_document()?;
    library
        .analyse_repository(&repository(2, true)?, true)
        .await??;
    let newer = library.only(document).await?;
    let tag = library.tag("tool").await?;
    tag_analysis(pool, OWNER, tag, newer).await?;
    set_favorite(pool, OWNER, newer, true).await?;

    let older = repository(1, true)?;
    for _ in 0..2 {
        library.analyse_repository(&older, true).await??;
        assert_eq!(library.only(document).await?, newer);
        assert_eq!(library.kept(newer).await?, (1, true, Vec::new(), 0));
    }
    library.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn what_both_analyses_have_is_kept_once() -> TestResult {
    let library = Library::create().await?;
    let pool = library.pool();
    let [other, file] = std::array::from_fn(|_| Uuid::now_v7());
    library.analyse_note(other, "Other.").await?;
    let other = library.only(other).await?;
    library.analyse_note(file, "One.").await?;
    let one = library.only(file).await?;
    library.analyse_note(file, "Two.").await?;
    let two = library.only(file).await?;
    // A client that still shows the first analysis organises it after the second one came.
    let tag = library.tag("both").await?;
    for output in [one, two] {
        tag_analysis(pool, OWNER, tag, output).await?;
    }
    let collection = library.collect(&[one, other, two]).await?;

    library.analyse_note(file, "Three.").await?;
    let three = library.only(file).await?;
    assert_eq!(library.order(collection).await?, [Some(three), Some(other)]);
    assert_eq!(library.kept(three).await?.0, 1);
    assert_eq!(library.kept(one).await?.0 + library.kept(two).await?.0, 0);
    library.database.cleanup().await?;
    Ok(())
}
