//! What stays away, and what comes back, after the user removed an item from the library.

use std::future::{Future, ready};
use std::pin::Pin;
use std::time::Duration;

use ratatoskr_document_contracts::{ContentDocumentExtracted, Document};
use ratatoskr_event_envelope::{EventEnvelope, EventPayload as _};
use ratatoskr_github_contracts::RepositoryAnalysisRequested;
use ratatoskr_identifiers::{BlobRef, Extensions, WireTimestamp};
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    AnalysisWork, BlobStore, DeferReason, DeferredDeliveries, DocumentIntake,
    DocumentIntakeOutcome, EventCause, FamilyPipeline, GenerationRequest, LibraryFamily,
    LibrarySource, LlmProvider, NewDeferredDelivery, NoteAdmission, NoteChange, NotesInbox,
    ProviderFailure, ProviderIdentity, ProviderResponse, ProviderUsage, RemovalOutcome,
    RepositoryReadmeError, RepositoryReadmeResolver, ScriptedProvider, bring_back,
    remove_from_library,
};
use ratatoskr_social_contracts::{SocialSourceCaptured, SocialSourceSnapshot};
use serde_json::{Value, json};
use uuid::Uuid;

mod archive_world;

use archive_world::{A, CONVERSATION, PROJECT, World};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
const STRANGER: &str = "user:018f0000-0000-7000-8000-000000000099";
const DOCUMENT: &str = "018f0000-0000-7000-8000-000000000a01";
const POST: &str = "018f0000-0000-7000-8000-000000000201";
const REPOSITORY: &str = "018f0000-0000-7000-8000-000000000701";
const REQUEST: &str = "018f0000-0000-7000-8000-000000000702";
const OPERATION: &str = "018f0000-0000-7000-8000-000000000a03";
const BEFORE: &str = "2026-08-17T10:00:00Z";
const REMOVED: &str = "2026-08-18T10:00:00Z";
const AFTER: &str = "2026-08-19T10:00:00Z";
const AGAIN: &str = "2026-08-20T10:00:00Z";

/// Later than the row of every source, which has the time of the database.
const LATEST: &str = "2098-01-01T00:00:00Z";

const ARTICLE: &str = r#"{"summary":"Quokkas crossed the island.","key_points":[{"text":"They were seen.","source_block_indexes":[0]}]}"#;
const SOCIAL: &str =
    r#"{"summary":"A post.","topics":[],"evidence_excerpt":"quokka","confidence":"grounded"}"#;

const REPOSITORY_ANSWER: &str = r#"{"summary":"A quokka library.","topics":["rust"],"evidence_excerpt":"owner/project","readme_evidence":"absent"}"#;

/// An event id that the producer minted at `instant`.
fn minted(instant: &str) -> TestResult<Uuid> {
    let seconds = u64::try_from(WireTimestamp::parse(instant)?.as_jiff().as_second())?;
    Ok(Uuid::new_v7(uuid::Timestamp::from_unix(
        uuid::NoContext,
        seconds,
        0,
    )))
}

fn response(json: &str) -> ProviderResponse {
    ProviderResponse {
        bytes: json.as_bytes().to_vec(),
        request_id: None,
        usage: ProviderUsage {
            input_tokens: 10,
            output_tokens: 5,
        },
    }
}

fn answers(json: &str, count: usize) -> ScriptedProvider {
    ScriptedProvider::new((0..count).map(|_| Ok(response(json))))
}

fn digest(digit: char) -> Value {
    json!({"algorithm": "sha256", "hex": digit.to_string().repeat(64)})
}

fn event(
    at: &str,
    tenant: &str,
    kind: &str,
    producer: &str,
    payload: &Value,
) -> TestResult<EventEnvelope> {
    Ok(serde_json::from_value(json!({
        "event_id": minted(at)?, "event_type": kind, "occurred_at": at, "producer": producer,
        "aggregate_id": format!("document:{DOCUMENT}"),
        "correlation_id": format!("operation:{OPERATION}"),
        "causation_id": "command:018f0000-0000-7000-8000-000000000a04",
        "tenant_id": tenant, "schema_version": 1, "payload": payload
    }))?)
}

fn article(at: &str, tenant: &str, operation: Option<&str>) -> TestResult<EventEnvelope> {
    let document: Document = serde_json::from_value(json!({
        "document_id": DOCUMENT, "source_address": "https://example.com/quokka",
        "content_digest": digest('a'), "title": "Quokka notes", "language": "en",
        "blocks": [{"kind": "paragraph", "block_id": "018f0000-0000-7000-8000-000000000b01",
                    "text": "Quokkas were seen in March."}],
        "provenance": []
    }))?;
    let document_blob: BlobRef = serde_json::from_value(json!({
        "owner_service": "ratatoskr-extractor", "digest": digest('a'),
        "media_type": "application/json", "length_bytes": 256
    }))?;
    let payload = serde_json::to_value(ContentDocumentExtracted {
        document,
        document_blob,
        operation_id: operation.map(str::parse).transpose()?,
        extensions: Extensions::new(),
    })?;
    event(
        at,
        tenant,
        ContentDocumentExtracted::EVENT_TYPE,
        "ratatoskr-extractor",
        &payload,
    )
}

fn post(text: &str, digit: char) -> TestResult<SocialSourceSnapshot> {
    Ok(serde_json::from_value(json!({
        "social_source_id": POST, "platform": "instagram", "external_post_id": "C0deShort",
        "owner": OWNER, "captured_at": BEFORE, "text": text, "content_digest": digest(digit),
        "acquisition": "browser_extension", "saved_authority": "explicit_user_capture",
        "completeness": "complete", "upstream_availability": "available"
    }))?)
}

struct Fixture {
    database: TestDatabase,
    root: TemporaryBlobRoot,
}

impl Fixture {
    async fn create() -> TestResult<Self> {
        Ok(Self {
            database: TestDatabase::create().await?,
            root: TemporaryBlobRoot::create().await?,
        })
    }

    fn blobs(&self) -> BlobStore {
        BlobStore::new(self.root.path(), 65_536)
    }

    async fn capture<P: LlmProvider>(
        &self,
        fact: &EventEnvelope,
        provider: &P,
    ) -> TestResult<DocumentIntakeOutcome> {
        let intake = DocumentIntake::new(&self.database.database, 4_000, Duration::from_secs(5));
        Ok(intake.accept(fact, provider, &self.blobs()).await?)
    }

    /// Delivers a fact about a post and says whether it was analysed.
    async fn deliver_post(
        &self,
        at: &str,
        text: (&str, char),
        operation: Option<&str>,
    ) -> TestResult<bool> {
        let source = post(text.0, text.1)?;
        let payload = serde_json::to_value(SocialSourceCaptured {
            source: source.clone(),
            operation_id: operation.map(str::parse).transpose()?,
            extensions: Extensions::new(),
        })?;
        let kind = SocialSourceCaptured::EVENT_TYPE;
        let fact = event(at, OWNER, kind, "ratatoskr-instagram", &payload)?;
        let provider = answers(SOCIAL, 1);
        let blobs = self.blobs();
        let limit = Duration::from_secs(5);
        let analysed = FamilyPipeline::new(&self.database.database, &provider, &blobs, limit)
            .accept_social(&fact, &source, operation.map(str::parse).transpose()?)
            .await?;
        Ok(analysed.is_some())
    }

    async fn remove(&self, source: &LibrarySource<'_>, at: &str) -> TestResult<RemovalOutcome> {
        remove(&self.database, &self.blobs(), source, at).await
    }

    async fn count(&self, sql: &'static str) -> TestResult<i64> {
        Ok(sqlx::query_scalar(sql)
            .fetch_one(self.database.database.pool())
            .await?)
    }

    async fn sources(&self) -> TestResult<i64> {
        self.count("select count(*) from knowledge.source_refs")
            .await
    }

    /// How many files the blob root has.
    fn files(&self) -> std::io::Result<usize> {
        fn walk(path: &std::path::Path) -> std::io::Result<usize> {
            let mut files = 0;
            for entry in std::fs::read_dir(path)? {
                let entry = entry?;
                files += if entry.file_type()?.is_dir() {
                    walk(&entry.path())?
                } else {
                    1
                };
            }
            Ok(files)
        }
        walk(self.root.path())
    }

    /// The code of every warning that an operation ended with.
    async fn warnings(&self) -> TestResult<Vec<String>> {
        Ok(sqlx::query_scalar(
            "select w ->> 'code' from knowledge.outbox,
                    jsonb_array_elements(payload -> 'payload' -> 'warnings') w
             where subject like '%operation%' order by 1",
        )
        .fetch_all(self.database.database.pool())
        .await?)
    }
}

async fn remove(
    database: &TestDatabase,
    blobs: &BlobStore,
    source: &LibrarySource<'_>,
    at: &str,
) -> TestResult<RemovalOutcome> {
    let at = WireTimestamp::parse(at)?;
    Ok(remove_from_library(&database.database, blobs, source, at).await?)
}

fn item(family: LibraryFamily, source_id: &str) -> TestResult<LibrarySource<'static>> {
    Ok(LibrarySource {
        tenant_ref: OWNER,
        family,
        source_id: source_id.parse()?,
    })
}

/// Everything goes with the item: the rows, the raw answer and the search entry. A copy of another
/// user stays.
#[tokio::test]
async fn a_removed_article_leaves_nothing_of_its_owner() -> TestResult {
    let fixture = Fixture::create().await?;
    for (tenant, answer) in [
        (OWNER, ARTICLE),
        (STRANGER, &ARTICLE.replace("seen", "met")),
    ] {
        fixture
            .capture(&article(BEFORE, tenant, None)?, &answers(answer, 1))
            .await?;
    }
    assert_eq!((fixture.sources().await?, fixture.files()?), (2, 2));

    let source = item(LibraryFamily::Article, DOCUMENT)?;
    assert_eq!(
        fixture.remove(&source, LATEST).await?,
        RemovalOutcome::Removed
    );

    for table in [
        "select count(*) from knowledge.source_refs",
        "select count(*) from knowledge.analysis_runs",
        "select count(*) from knowledge.analysis_attempts",
        "select count(*) from knowledge.analysis_outputs",
        "select count(*) from knowledge.search_documents",
        "select count(*) from knowledge.search_projection_inputs",
        "select count(*) from knowledge.source_refs where tenant_ref like '%99'",
    ] {
        assert_eq!(fixture.count(table).await?, 1, "{table}");
    }
    assert_eq!(fixture.files()?, 1);
    assert_eq!(
        fixture
            .count("select count(*) from knowledge.blob_erasure_queue")
            .await?,
        0
    );
    fixture.database.cleanup().await?;
    Ok(())
}

/// A fact that was made before the removal brings nothing back, and its operation ends with the
/// reason. The user can send the page again.
#[tokio::test]
async fn an_article_returns_only_with_a_later_fact() -> TestResult {
    let fixture = Fixture::create().await?;
    let source = item(LibraryFamily::Article, DOCUMENT)?;
    assert_eq!(
        fixture.remove(&source, REMOVED).await?,
        RemovalOutcome::Removed
    );

    let provider = answers(ARTICLE, 1);
    let late = article(BEFORE, OWNER, Some(OPERATION))?;
    assert_eq!(
        fixture.capture(&late, &provider).await?,
        DocumentIntakeOutcome::Removed
    );
    assert_eq!((provider.call_count()?, fixture.sources().await?), (0, 0));
    assert_eq!(
        fixture.warnings().await?,
        ["knowledge.analysis.source_removed"]
    );

    assert_eq!(
        fixture
            .capture(&article(AFTER, OWNER, None)?, &provider)
            .await?,
        DocumentIntakeOutcome::Analysed
    );
    assert_eq!(fixture.sources().await?, 1);
    fixture.database.cleanup().await?;
    Ok(())
}

/// A request that is repeated because its answer was lost must not take what the user sent since.
#[tokio::test]
async fn a_repeated_request_leaves_what_came_after_it() -> TestResult {
    let fixture = Fixture::create().await?;
    let source = item(LibraryFamily::Article, DOCUMENT)?;
    let provider = answers(ARTICLE, 1);
    fixture.remove(&source, REMOVED).await?;
    fixture
        .capture(&article(AFTER, OWNER, None)?, &provider)
        .await?;
    assert_eq!(
        fixture.remove(&source, REMOVED).await?,
        RemovalOutcome::Removed
    );
    assert_eq!(fixture.sources().await?, 1);

    // The same holds in a database that was restored without the row of the removal.
    sqlx::query("delete from knowledge.removed_sources")
        .execute(fixture.database.database.pool())
        .await?;
    assert_eq!(
        fixture.remove(&source, REMOVED).await?,
        RemovalOutcome::Kept
    );
    // It also holds when the restored database has an earlier removal and its return.
    sqlx::query(
        "insert into knowledge.removed_sources
             (tenant_ref, source_id, family, removed_at, brought_back_at)
         values ($1, $2, 'article', $3::timestamptz, $3::timestamptz)",
    )
    .bind(source.tenant_ref)
    .bind(DOCUMENT)
    .bind(BEFORE)
    .execute(fixture.database.database.pool())
    .await?;
    assert_eq!(
        fixture.remove(&source, REMOVED).await?,
        RemovalOutcome::Kept
    );
    assert_eq!(fixture.sources().await?, 1);

    // A new request is another one.
    assert_eq!(
        fixture.remove(&source, LATEST).await?,
        RemovalOutcome::Removed
    );
    assert_eq!(fixture.sources().await?, 0);
    fixture.database.cleanup().await?;
    Ok(())
}

/// The provider of a run whose source is removed during the call.
struct RemovedMeanwhile<'a> {
    fixture: &'a Fixture,
    source: LibrarySource<'a>,
}

impl LlmProvider for RemovedMeanwhile<'_> {
    fn identity(&self) -> ProviderIdentity {
        answers(ARTICLE, 0).identity()
    }

    async fn generate_json(
        &self,
        _request: GenerationRequest,
    ) -> Result<ProviderResponse, ProviderFailure> {
        let removed = self.fixture.remove(&self.source, LATEST).await;
        assert!(matches!(removed, Ok(RemovalOutcome::Removed)));
        Ok(response(ARTICLE))
    }
}

/// The answer of a call that ran during the removal is the text of the removed page in other words.
/// It is not kept, and the operation says why there is no analysis.
#[tokio::test]
async fn a_running_call_leaves_nothing_after_the_removal() -> TestResult {
    let fixture = Fixture::create().await?;
    let provider = RemovedMeanwhile {
        fixture: &fixture,
        source: item(LibraryFamily::Article, DOCUMENT)?,
    };
    let fact = article(BEFORE, OWNER, Some(OPERATION))?;
    assert_eq!(
        fixture.capture(&fact, &provider).await?,
        DocumentIntakeOutcome::Removed
    );
    assert_eq!((fixture.sources().await?, fixture.files()?), (0, 0));
    assert_eq!(
        fixture.warnings().await?,
        ["knowledge.analysis.source_removed"]
    );
    fixture.database.cleanup().await?;
    Ok(())
}

/// A synchronization states a post again without a wish of the user, so it does not count. A sent
/// link does.
#[tokio::test]
async fn a_post_returns_when_its_link_is_sent_and_not_when_it_is_synchronized() -> TestResult {
    let fixture = Fixture::create().await?;
    assert!(
        fixture
            .deliver_post(BEFORE, ("a quokka", 'a'), None)
            .await?
    );
    let source = item(LibraryFamily::Social, POST)?;
    fixture.remove(&source, LATEST).await?;
    assert_eq!((fixture.sources().await?, fixture.files()?), (0, 0));

    // The capture of the synchronization is later than the removal.
    let later = "2099-08-19T10:00:00Z";
    assert!(
        !fixture
            .deliver_post(later, ("a new quokka", 'b'), None)
            .await?
    );
    assert!(
        !fixture
            .deliver_post(AFTER, ("an old quokka", 'c'), Some(OPERATION))
            .await?,
        "a link that was sent before the removal does not count"
    );
    assert_eq!(fixture.sources().await?, 0);
    assert_eq!(
        fixture
            .count("select count(*) from knowledge.source_analysis_inbox")
            .await?,
        0,
        "the text of a refused post is not stored"
    );

    let sent = "018f0000-0000-7000-8000-000000000a07";
    assert!(
        fixture
            .deliver_post("2099-08-20T10:00:00Z", ("a sent quokka", 'd'), Some(sent))
            .await?
    );
    let next = "2099-08-21T10:00:00Z";
    assert!(
        fixture
            .deliver_post(next, ("an edited quokka", 'e'), None)
            .await?
    );
    fixture.database.cleanup().await?;
    Ok(())
}

/// Conversations and projects come again with every import, also when they changed.
#[tokio::test]
async fn an_archived_source_stays_away_until_it_is_brought_back() -> TestResult {
    let world = World::create().await?;
    let blob_root = TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(blob_root.path(), 65_536);
    for (family, id) in [
        (LibraryFamily::AiArchiveConversation, CONVERSATION),
        (LibraryFamily::AiArchiveProject, PROJECT),
    ] {
        let source = item(family, id)?;
        assert!(!bring_back(&world.database.database, &source).await?);
        remove(&world.database, &blobs, &source, REMOVED).await?;
    }
    let refused = world.deliver(1, A, "Quokkas", &["secret one"]).await?;
    assert_eq!(
        refused,
        ratatoskr_knowledge::SourceInboxAdmission::Tombstoned
    );
    assert!(!world.holds("secret one").await?);

    for (family, id) in [
        (LibraryFamily::AiArchiveConversation, CONVERSATION),
        (LibraryFamily::AiArchiveProject, PROJECT),
    ] {
        let source = item(family, id)?;
        assert!(bring_back(&world.database.database, &source).await?);
        assert!(bring_back(&world.database.database, &source).await?);
    }
    let accepted = world.deliver(2, A, "Quokkas", &["secret two"]).await?;
    assert_eq!(
        accepted,
        ratatoskr_knowledge::SourceInboxAdmission::AcceptedCurrent
    );
    world.deliver_project(3, A, "Rust").await?;
    world.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_note_stays_away_until_it_is_brought_back() -> TestResult {
    let fixture = Fixture::create().await?;
    let file_id = Uuid::now_v7();
    let source = item(LibraryFamily::Note, &file_id.to_string())?;
    let inbox = NotesInbox::new(&fixture.database.database);
    let change = |connection_sequence| NoteChange {
        tenant_ref: OWNER,
        connection_id: Uuid::from_u128(7),
        file_id,
        connection_sequence,
    };
    assert_eq!(
        inbox.accept_change(&change(1)).await?,
        NoteAdmission::Current
    );
    fixture.remove(&source, REMOVED).await?;
    for sequence in [1, 2] {
        assert_eq!(
            inbox.accept_change(&change(sequence)).await?,
            NoteAdmission::Stale
        );
    }
    bring_back(&fixture.database.database, &source).await?;
    assert_eq!(
        inbox.accept_change(&change(3)).await?,
        NoteAdmission::Current
    );
    // The removal of the file in the vault is still applied while the note is away.
    fixture.remove(&source, AGAIN).await?;
    assert_eq!(
        inbox.accept_deletion(&change(4)).await?,
        NoteAdmission::Current
    );
    fixture.database.cleanup().await?;
    Ok(())
}

struct NoReadme;

impl RepositoryReadmeResolver for NoReadme {
    fn read_readme<'a>(
        &'a self,
        _reference: &'a BlobRef,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, RepositoryReadmeError>> + Send + 'a>> {
        Box::pin(ready(Err(RepositoryReadmeError::Unavailable)))
    }
}

fn request() -> TestResult<RepositoryAnalysisRequested> {
    Ok(serde_json::from_value(json!({
        "owner": OWNER, "repository_id": REPOSITORY, "github_repository_numeric_id": 42,
        "request_id": REQUEST,
        "source_revision": {
            "attributes_digest": digest('a'), "readme": {"state": "absent", "reason": "not_found"}
        },
        "repository_attributes": {
            "repository_full_name": "owner/project", "description": "A quokka library.",
            "primary_language": null
        },
        "requested_contract": "repository_analysis", "idempotency_key": digest('b')
    }))?)
}

/// The Catalog keeps a request open until it has an answer, so one that waits when the user removes
/// the repository gets one, and so does every later one.
#[tokio::test]
async fn a_request_for_a_removed_repository_is_answered() -> TestResult {
    let fixture = Fixture::create().await?;
    let source = item(LibraryFamily::Repository, REPOSITORY)?;
    let request = request()?;
    let cause = EventCause {
        event_id: minted(BEFORE)?,
        correlation_id: format!("operation:{OPERATION}").parse()?,
    };
    let consumer = ratatoskr_knowledge::RepositoryAnalysisConsumer::new(&fixture.database.database);
    consumer.accept(&request, &cause).await?;
    fixture.remove(&source, REMOVED).await?;
    let answered = "select count(*) from knowledge.outbox
         where subject = 'evt.knowledge.repository_analysis.failed.v1'
           and payload -> 'payload' ->> 'failure_code' = 'not_authorized'
           and payload -> 'payload' -> 'retryable' = 'false'::jsonb";
    assert_eq!(fixture.count(answered).await?, 1);

    let mut later = request.clone();
    later.request_id = "018f0000-0000-7000-8000-000000000703".parse()?;
    later.idempotency_key = serde_json::from_value(digest('c'))?;
    let provider = answers(REPOSITORY_ANSWER, 1);
    let blobs = fixture.blobs();
    let limit = Duration::from_secs(5);
    let pipeline = FamilyPipeline::new(&fixture.database.database, &provider, &blobs, limit);
    for request in [&request, &later] {
        let refused = pipeline
            .execute_repository(request, &cause, &NoReadme)
            .await;
        assert!(
            matches!(&refused, Err(error) if error.is_removed()),
            "{refused:?}"
        );
        assert!(consumer.refuse_if_removed(request, &cause).await?);
    }
    assert_eq!(fixture.count(answered).await?, 2);
    assert_eq!(provider.call_count()?, 0);
    assert_eq!(
        fixture
            .count("select count(*) from knowledge.repository_analysis_requests")
            .await?,
        0,
        "the attributes of the repository are not stored"
    );

    bring_back(&fixture.database.database, &source).await?;
    assert!(!consumer.refuse_if_removed(&later, &cause).await?);
    pipeline
        .execute_repository(&later, &cause, &NoReadme)
        .await?;
    assert_eq!((provider.call_count()?, fixture.sources().await?), (1, 1));
    fixture.database.cleanup().await?;
    Ok(())
}

/// A delivery that waits for the budget holds the whole text.
#[tokio::test]
async fn a_delivery_of_a_removed_source_is_not_stored_to_wait() -> TestResult {
    let fixture = Fixture::create().await?;
    let source = item(LibraryFamily::Article, DOCUMENT)?;
    fixture.remove(&source, REMOVED).await?;
    let stored = DeferredDeliveries::new(&fixture.database.database)
        .store(
            &NewDeferredDelivery {
                event_id: Uuid::now_v7(),
                family: "documents",
                tenant_ref: OWNER,
                source_id: DOCUMENT,
                archive_id: None,
                operation_id: None,
                work: AnalysisWork::New,
                envelope: b"{}",
            },
            DeferReason::Budget,
            Duration::from_secs(1),
        )
        .await;
    assert!(stored.is_err());
    assert_eq!(
        fixture
            .count("select count(*) from knowledge.deferred_deliveries")
            .await?,
        0
    );
    fixture.database.cleanup().await?;
    Ok(())
}
