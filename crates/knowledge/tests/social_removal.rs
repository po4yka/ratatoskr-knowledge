//! The order of a removal and the captures of one post. A producer repeats a removal until it is
//! acknowledged, so an old one can arrive after a newer capture of the same post.
//!
//! The producer mints an event id when it records the fact. `captured_at` can come from the clock
//! of a browser, so it does not decide.

use std::time::Duration;

use ratatoskr_identifiers::WireTimestamp;
use ratatoskr_knowledge::test_support::{TemporaryBlobRoot, TestDatabase};
use ratatoskr_knowledge::{
    BlobStore, FamilyPipeline, ProviderResponse, ProviderUsage, ScriptedProvider, SearchQuery,
    SourceInbox, SourceInboxAdmission, search_page,
};
use ratatoskr_social_contracts::{SocialSourceRemoved, SocialSourceSnapshot};
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
const SOURCE: &str = "018f0000-0000-7000-8000-000000000201";
const BEFORE: &str = "2026-08-17T10:00:00Z";
const REMOVED: &str = "2026-08-18T10:00:00Z";
const AFTER: &str = "2026-08-19T10:00:00Z";
const LATER: &str = "2026-08-20T10:00:00Z";

/// An event id that the producer minted at `instant`.
fn minted(instant: &str) -> TestResult<Uuid> {
    let at = WireTimestamp::parse(instant)?.as_jiff();
    let seconds = u64::try_from(at.as_second())?;
    Ok(Uuid::new_v7(uuid::Timestamp::from_unix(
        uuid::NoContext,
        seconds,
        0,
    )))
}

fn post(captured_at: &str, digest: char, text: &str) -> TestResult<SocialSourceSnapshot> {
    Ok(serde_json::from_value(serde_json::json!({
        "social_source_id": SOURCE, "platform": "instagram", "external_post_id": "C0deShort",
        "owner": OWNER, "captured_at": captured_at, "text": text,
        "content_digest": {"algorithm": "sha256", "hex": digest.to_string().repeat(64)},
        "acquisition": "browser_extension", "saved_authority": "explicit_user_capture",
        "completeness": "complete", "upstream_availability": "available"
    }))?)
}

fn removal() -> TestResult<SocialSourceRemoved> {
    Ok(serde_json::from_value(serde_json::json!({
        "social_source_id": SOURCE, "owner": OWNER, "reason": "user_requested",
        "removed_at": REMOVED
    }))?)
}

struct Fixture {
    database: TestDatabase,
    root: TemporaryBlobRoot,
    provider: ScriptedProvider,
}

impl Fixture {
    async fn create() -> TestResult<Self> {
        let answer = ProviderResponse {
            bytes: br#"{"summary":"Useful post.","topics":[],"evidence_excerpt":"useful post","confidence":"grounded"}"#.to_vec(),
            request_id: None,
            usage: ProviderUsage { input_tokens: 5, output_tokens: 5 },
        };
        Ok(Self {
            database: TestDatabase::create().await?,
            root: TemporaryBlobRoot::create().await?,
            provider: ScriptedProvider::new(std::array::from_fn::<_, 3, _>(|_| Ok(answer.clone()))),
        })
    }

    /// Claims a capture and analyses it when it is the current revision.
    async fn capture(
        &self,
        minted_at: &str,
        post: &SocialSourceSnapshot,
    ) -> TestResult<(Uuid, SourceInboxAdmission)> {
        let inbox = SourceInbox::new(&self.database.database);
        let event_id = minted(minted_at)?;
        let admission = inbox
            .accept_social(event_id, "social.source.captured.v1", post)
            .await?;
        if admission == SourceInboxAdmission::AcceptedCurrent {
            let blobs = BlobStore::new(self.root.path(), 65_536);
            FamilyPipeline::new(
                &self.database.database,
                &self.provider,
                &blobs,
                Duration::from_secs(5),
            )
            .execute_social_event(&inbox, event_id)
            .await?;
        }
        Ok((event_id, admission))
    }

    async fn remove(&self) -> TestResult<SourceInboxAdmission> {
        Ok(SourceInbox::new(&self.database.database)
            .accept_social_removed(minted(REMOVED)?, &removal()?)
            .await?)
    }

    async fn found(&self, term: &str) -> TestResult<usize> {
        let query = SearchQuery::new(OWNER.to_owned(), term, 10, 0)?;
        Ok(search_page(self.database.database.pool(), &query)
            .await?
            .results
            .len())
    }

    async fn count(&self, table: &str) -> TestResult<i64> {
        let sql = format!("select count(*) from knowledge.{table}");
        // The table name is a literal of the test.
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_one(self.database.database.pool())
            .await?)
    }

    async fn head(&self) -> TestResult<Option<Uuid>> {
        Ok(
            sqlx::query_scalar("select inbox_event_id from knowledge.source_analysis_heads")
                .fetch_optional(self.database.database.pool())
                .await?,
        )
    }

    /// Stores `event_id` as a delivery that waits for the budget.
    async fn wait(&self, event_id: Uuid) -> TestResult {
        sqlx::query(
            "insert into knowledge.deferred_deliveries
                 (event_id, family, tenant_ref, source_id, envelope, reason, work, next_attempt_at)
             values ($1, 'social', $2, $3, '{}', 'budget', 'new', now())",
        )
        .bind(event_id)
        .bind(OWNER)
        .bind(SOURCE)
        .execute(self.database.database.pool())
        .await?;
        Ok(())
    }
}

/// The browser clock of the new capture is right, slow or fast. The post is the same or edited.
#[tokio::test]
async fn a_late_removal_deletes_nothing_that_came_after_it() -> TestResult {
    for captured_at in [AFTER, BEFORE, LATER] {
        for digest in ['a', 'b'] {
            let fixture = Fixture::create().await?;
            let old = post(BEFORE, 'a', "A useful post about zanzibar.")?;
            let (old_event, _) = fixture.capture(BEFORE, &old).await?;
            fixture.wait(old_event).await?;
            let text = if digest == 'a' { "zanzibar" } else { "quokkas" };
            let new = post(captured_at, digest, &format!("A useful post about {text}."))?;
            let (new_event, admission) = fixture.capture(AFTER, &new).await?;
            assert_eq!(admission, SourceInboxAdmission::AcceptedCurrent);
            fixture.wait(new_event).await?;

            assert_eq!(
                fixture.remove().await?,
                SourceInboxAdmission::AcceptedCurrent,
                "the removal is applied and acknowledged"
            );
            assert_eq!(fixture.head().await?, Some(new_event));
            assert_eq!(fixture.found(text).await?, 1);
            for table in [
                "source_refs",
                "analysis_outputs",
                "search_documents",
                "source_analysis_inbox",
                "deferred_deliveries",
                "social_tombstones",
            ] {
                assert_eq!(fixture.count(table).await?, 1, "{table}, {digest}");
            }
            assert_eq!(
                fixture.remove().await?,
                SourceInboxAdmission::AcceptedCurrent
            );
            assert_eq!(fixture.head().await?, Some(new_event));
            fixture.database.cleanup().await?;
        }
    }
    Ok(())
}

/// A browser clock that runs ahead cannot save a post from the removal that followed its capture.
#[tokio::test]
async fn a_removal_deletes_an_earlier_capture_whatever_its_browser_clock_said() -> TestResult {
    let fixture = Fixture::create().await?;
    let ahead = post(AFTER, 'a', "A useful post about zanzibar.")?;
    fixture.capture(BEFORE, &ahead).await?;
    assert_eq!(fixture.found("zanzibar").await?, 1);
    fixture.remove().await?;
    assert_eq!(fixture.found("zanzibar").await?, 0);
    assert_eq!(fixture.count("source_refs").await?, 0);
    assert_eq!(fixture.head().await?, None);

    let (_, again) = fixture.capture(BEFORE, &ahead).await?;
    assert_eq!(again, SourceInboxAdmission::Tombstoned);
    assert_eq!(fixture.head().await?, None);
    fixture.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_capture_after_an_applied_removal_is_analysed_like_a_new_one() -> TestResult {
    for captured_at in [AFTER, BEFORE] {
        let fixture = Fixture::create().await?;
        let old = post(BEFORE, 'a', "A useful post about zanzibar.")?;
        fixture.capture(BEFORE, &old).await?;
        fixture.remove().await?;

        let new = post(captured_at, 'a', "A useful post about zanzibar.")?;
        let (event, admission) = fixture.capture(AFTER, &new).await?;
        assert_eq!(admission, SourceInboxAdmission::AcceptedCurrent);
        assert_eq!(fixture.head().await?, Some(event));
        assert_eq!(fixture.found("zanzibar").await?, 1);
        assert_eq!(fixture.provider.call_count()?, 2);
        fixture.database.cleanup().await?;
    }
    Ok(())
}

/// A capture without a text does not replace one with a text, so the removal can take the current
/// one. The latest capture that stays takes its place, whatever the browser clocks said.
#[tokio::test]
async fn the_latest_capture_becomes_current_when_the_removal_takes_the_current_one() -> TestResult {
    let fixture = Fixture::create().await?;
    let old = post(BEFORE, 'a', "A useful post about zanzibar.")?;
    fixture.capture(BEFORE, &old).await?;
    let mut latest = None;
    for (minted_at, captured_at, digest) in [(AFTER, LATER, 'b'), (LATER, BEFORE, 'c')] {
        let mut linked = post(captured_at, digest, "A link.")?;
        linked.text = None;
        let (event, admission) = fixture.capture(minted_at, &linked).await?;
        assert_eq!(admission, SourceInboxAdmission::AcceptedHistorical);
        latest = Some(event);
    }

    fixture.remove().await?;
    assert_eq!(fixture.head().await?, latest);
    assert_eq!(fixture.found("zanzibar").await?, 0);
    assert_eq!(fixture.count("source_refs").await?, 0);
    fixture.database.cleanup().await?;
    Ok(())
}

/// The browser clocks of both captures ran ahead of the removal.
#[tokio::test]
async fn a_removal_deletes_the_earlier_captures_with_and_without_a_text() -> TestResult {
    let fixture = Fixture::create().await?;
    let with_text = post(LATER, 'a', "A useful post about zanzibar.")?;
    let (first, _) = fixture.capture(BEFORE, &with_text).await?;
    let mut without_text = post(LATER, 'b', "A link.")?;
    without_text.text = None;
    let (_, admission) = fixture
        .capture("2026-08-17T11:00:00Z", &without_text)
        .await?;
    assert_eq!(admission, SourceInboxAdmission::AcceptedHistorical);
    assert_eq!(fixture.head().await?, Some(first));

    fixture.remove().await?;
    assert_eq!(fixture.head().await?, None);
    assert_eq!(fixture.count("source_analysis_inbox").await?, 0);
    assert_eq!(fixture.found("zanzibar").await?, 0);

    let new = post(BEFORE, 'c', "A useful post about quokkas.")?;
    let (event, admission) = fixture.capture(AFTER, &new).await?;
    assert_eq!(admission, SourceInboxAdmission::AcceptedCurrent);
    assert_eq!(fixture.head().await?, Some(event));
    assert_eq!(fixture.found("quokkas").await?, 1);
    fixture.database.cleanup().await?;
    Ok(())
}
