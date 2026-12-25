//! The fact that repairs an archived conversation or project after a privacy deletion takes the
//! analyses of the earlier revisions with it, before the new analysis runs.

use ratatoskr_knowledge::{
    CollectionTarget, SourceInboxAdmission, add_collection_item, create_collection, create_tag,
    read_analysis, set_favorite, tag_analysis, tag_name,
};
use uuid::Uuid;

mod archive_world;

use archive_world::*;

/// The archive S had the deleted text, and the later archive O was announced with it because the
/// row of the conversation held it.
async fn text_in_another_archive(world: &World) -> TestResult<Uuid> {
    world.deliver(1, A, "Notes", &["Old"]).await?;
    world.analyse(1).await?;
    world.deliver(2, S, "Notes", &["Secret"]).await?;
    world.analyse(2).await?;
    world.deliver(3, O, "Notes", &["Secret", "Second"]).await?;
    world.analyse(3).await?;
    Ok(world.found("Secret").await?.ok_or("not shown")?)
}

/// The same after the deletion of S. The tombstone names S only.
async fn deleted_text_in_another_archive(world: &World) -> TestResult<Uuid> {
    let shown = text_in_another_archive(world).await?;
    world.delete_archive(4, S).await?;
    assert_eq!(
        world.found("Secret").await?,
        Some(shown),
        "O still holds it"
    );
    Ok(shown)
}

#[tokio::test]
async fn a_repair_removes_the_deleted_text_before_the_new_analysis() -> TestResult {
    let world = World::create().await?;
    let shown = deleted_text_in_another_archive(&world).await?;

    // The repair names the earliest archive, which was imported before O.
    let repair = ["Old", "Second"];
    assert_eq!(
        world.deliver(5, A, "Notes", &repair).await?,
        SourceInboxAdmission::AcceptedCurrent
    );

    assert_eq!(world.found("Secret").await?, None);
    assert!(!world.is_readable(shown).await?);
    assert!(!world.holds("Secret").await?);
    for table in [
        "select count(*) from knowledge.embedding_chunks",
        "select count(*) from knowledge.analysis_attempts",
        "select count(*) from knowledge.analysis_runs",
        "select count(*) from knowledge.source_refs",
    ] {
        assert_eq!(world.count(table).await?, 0, "{table}");
    }
    assert!(
        world
            .count("select count(*) from knowledge.blob_erasure_queue")
            .await?
            > 0,
        "the raw responses are queued for erasure"
    );
    world.assert_only_delivery(5).await?;

    // The process stopped before the analysis: the redelivery finds the head and its text.
    assert_eq!(
        world.deliver(5, A, "Notes", &repair).await?,
        SourceInboxAdmission::Duplicate
    );
    world.assert_only_delivery(5).await?;
    assert_eq!(world.analyse(5).await?, 1);
    let new = world.found("Second").await?.ok_or("not shown")?;
    assert!(world.is_readable(new).await?);

    // The tombstone is older than the head now, so a later import is an ordinary revision.
    world
        .deliver(6, O, "Notes", &["Old", "Second", "Third"])
        .await?;
    assert_eq!(world.found("Second").await?, Some(new));
    world.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn without_a_deletion_the_old_analysis_answers_until_the_new_one_is_there() -> TestResult {
    let world = World::create().await?;
    world.deliver(1, A, "Notes", &["Old"]).await?;
    world.analyse(1).await?;
    let old = world.found("Old").await?.ok_or("not shown")?;

    world.deliver(2, O, "Notes", &["New"]).await?;
    assert_eq!(world.found("Old").await?, Some(old));
    assert!(world.is_readable(old).await?);
    assert_eq!(
        world
            .count("select count(*) from knowledge.embedding_chunks")
            .await?,
        1
    );

    world.analyse(2).await?;
    assert_eq!(world.found("Old").await?, None);
    assert!(world.found("New").await?.is_some());
    world.database.cleanup().await?;
    Ok(())
}

/// An import after the deletion is an ordinary revision: the head before it was right already.
#[tokio::test]
async fn a_later_import_after_a_deletion_keeps_the_analysis_until_the_new_one_is_there()
-> TestResult {
    let world = World::create().await?;
    world.deliver(1, O, "Notes", &["Secret"]).await?;
    world.analyse(1).await?;
    let secret = world.found("Secret").await?.ok_or("not shown")?;
    world.deliver(2, A, "Notes", &["Old"]).await?;
    world.analyse(2).await?;
    let old = world.found("Old").await?.ok_or("not shown")?;
    let tag = create_tag(world.pool(), OWNER, tag_name("kept")?).await?;
    tag_analysis(world.pool(), OWNER, tag, old).await?;
    world.delete_archive(3, S).await?;

    world.deliver(4, LATER, "Notes", &["Old", "Later"]).await?;

    assert_eq!(world.found("Old").await?, Some(old));
    let view = read_analysis(&world.database.database, OWNER, old).await?;
    assert_eq!(view.tags.len(), 1);
    assert!(!world.is_readable(secret).await?, "an older revision goes");
    assert!(!world.holds("Secret").await?);

    assert_eq!(world.analyse(4).await?, 1);
    let new = world.found("Later").await?.ok_or("not shown")?;
    let view = read_analysis(&world.database.database, OWNER, new).await?;
    assert_eq!(view.tags.len(), 1, "the tag is on the new analysis");
    world.database.cleanup().await?;
    Ok(())
}

/// The repair of an archive that was never announced carries the instant of the deletion.
#[tokio::test]
async fn a_fact_with_the_instant_of_the_tombstone_is_a_repair() -> TestResult {
    let world = World::create().await?;
    deleted_text_in_another_archive(&world).await?;
    world.deliver(5, AT_DELETION, "Notes", &["Old"]).await?;
    assert!(!world.holds("Secret").await?);
    world.database.cleanup().await?;
    Ok(())
}

/// The repair failed at first, and a later import overtook it. The later import spared the head
/// before it, because nothing said that the repair was still to come.
#[tokio::test]
async fn a_repair_that_a_later_import_overtook_still_removes_the_deleted_text() -> TestResult {
    let world = World::create().await?;
    deleted_text_in_another_archive(&world).await?;
    world.deliver(6, LATER, "Notes", &["Old", "Later"]).await?;
    assert!(world.holds("Secret").await?);

    assert_eq!(
        world.deliver(5, A, "Notes", &["Old"]).await?,
        SourceInboxAdmission::AcceptedHistorical
    );

    assert!(!world.holds("Secret").await?);
    assert!(world.inbox().is_current_head(event(6)).await?);
    assert_eq!(world.analyse(6).await?, 1);
    assert!(world.found("Later").await?.is_some());
    world.database.cleanup().await?;
    Ok(())
}

/// The tombstone failed at first, and its repair was handled before it.
#[tokio::test]
async fn a_tombstone_after_its_repair_removes_the_deleted_text() -> TestResult {
    let world = World::create().await?;
    let secret = text_in_another_archive(&world).await?;
    world.deliver(5, A, "Notes", &["Old", "Second"]).await?;
    assert_eq!(world.found("Secret").await?, Some(secret));

    world.delete_archive(4, S).await?;

    assert_eq!(world.found("Secret").await?, None);
    assert!(!world.is_readable(secret).await?);
    assert!(!world.holds("Secret").await?);
    world.assert_only_delivery(5).await?;
    assert_eq!(world.analyse(5).await?, 1);
    assert!(world.found("Second").await?.is_some());
    world.database.cleanup().await?;
    Ok(())
}

/// The repair has its analysis when the tombstone comes. That analysis stays.
#[tokio::test]
async fn a_tombstone_after_an_analysed_repair_keeps_that_analysis() -> TestResult {
    let world = World::create().await?;
    let secret = text_in_another_archive(&world).await?;
    world.deliver(5, A, "Notes", &["Old", "Second"]).await?;
    world.analyse(5).await?;
    let new = world.found("Second").await?.ok_or("not shown")?;

    world.delete_archive(4, S).await?;

    assert!(!world.is_readable(secret).await?);
    assert!(!world.holds("Secret").await?);
    assert_eq!(world.found("Second").await?, Some(new));
    assert!(world.is_readable(new).await?);
    world.database.cleanup().await?;
    Ok(())
}

/// The repair and a later import were both handled before the tombstone.
#[tokio::test]
async fn a_late_tombstone_finds_its_repair_behind_a_later_import() -> TestResult {
    let world = World::create().await?;
    let secret = text_in_another_archive(&world).await?;
    world.deliver(5, A, "Notes", &["Old"]).await?;
    world.deliver(6, LATER, "Notes", &["Old", "Later"]).await?;
    assert_eq!(world.found("Secret").await?, Some(secret));

    world.delete_archive(4, S).await?;

    assert!(!world.holds("Secret").await?);
    assert!(world.inbox().is_current_head(event(6)).await?);
    world.database.cleanup().await?;
    Ok(())
}

/// No fact repairs the conversation, so the deletion did not touch it.
#[tokio::test]
async fn a_late_tombstone_leaves_a_later_import_and_the_analysis_before_it() -> TestResult {
    let world = World::create().await?;
    world.deliver(1, A, "Notes", &["Old"]).await?;
    world.analyse(1).await?;
    let old = world.found("Old").await?.ok_or("not shown")?;
    world.deliver(5, LATER, "Notes", &["Old", "Later"]).await?;

    world.delete_archive(4, S).await?;

    assert_eq!(world.found("Old").await?, Some(old));
    assert!(world.is_readable(old).await?);
    assert!(world.inbox().is_current_head(event(5)).await?);
    world.database.cleanup().await?;
    Ok(())
}

/// The tombstone took the head, and an older revision under another archive had the text too.
#[tokio::test]
async fn a_repair_removes_older_revisions_when_the_deletion_took_the_head() -> TestResult {
    let world = World::create().await?;
    world.deliver(1, O, "Notes", &["Secret"]).await?;
    world.analyse(1).await?;
    let older = world.found("Secret").await?.ok_or("not shown")?;
    world.deliver(2, S, "Notes", &["Secret", "More"]).await?;
    world.analyse(2).await?;
    world.delete_archive(3, S).await?;

    world.deliver(4, A, "Notes", &["Old"]).await?;

    assert!(!world.is_readable(older).await?);
    assert!(!world.holds("Secret").await?);
    world.assert_only_delivery(4).await?;
    world.database.cleanup().await?;
    Ok(())
}

/// A deletion that is delivered before an older fact covers that fact too.
#[tokio::test]
async fn the_order_of_the_events_decides_and_not_their_arrival() -> TestResult {
    let world = World::create().await?;
    world.delete_archive(2, S).await?;
    world.deliver(1, O, "Notes", &["Secret"]).await?;
    world.analyse(1).await?;

    world.deliver(3, A, "Notes", &["Old"]).await?;

    assert!(!world.holds("Secret").await?);
    world.assert_only_delivery(3).await?;
    world.database.cleanup().await?;
    Ok(())
}

/// The text that is left was analysed before the deleted text came. That analysis says nothing of
/// the deleted text, so it stays, and what the user keeps goes to it.
#[tokio::test]
async fn an_analysis_of_the_text_that_is_left_stays_and_takes_the_tags() -> TestResult {
    let world = World::create().await?;
    world.deliver(1, A, "Notes", &["Old"]).await?;
    world.analyse(1).await?;
    let old = world.found("Old").await?.ok_or("not shown")?;
    world.deliver(2, O, "Notes", &["Secret"]).await?;
    world.analyse(2).await?;
    let secret = world.found("Secret").await?.ok_or("not shown")?;
    let tag = create_tag(world.pool(), OWNER, tag_name("kept")?).await?;
    tag_analysis(world.pool(), OWNER, tag, secret).await?;
    set_favorite(world.pool(), OWNER, secret, true).await?;
    let list = create_collection(world.pool(), OWNER, "List").await?;
    let place = CollectionTarget::Analysis(secret);
    add_collection_item(world.pool(), OWNER, list, place, None).await?;
    world.delete_archive(3, S).await?;

    world.deliver(4, A, "Notes", &["Old"]).await?;

    assert!(!world.holds("Secret").await?);
    assert!(!world.is_readable(secret).await?);
    let view = read_analysis(&world.database.database, OWNER, old).await?;
    assert_eq!((view.tags.len(), view.favorite), (1, true));
    assert_eq!(
        world
            .count("select count(*) from knowledge.collection_items")
            .await?,
        1
    );
    assert_eq!(world.analyse(4).await?, 0, "no second model call");
    assert_eq!(world.found("Old").await?, Some(old));
    world.database.cleanup().await?;
    Ok(())
}

/// The digest of a conversation does not cover its title.
#[tokio::test]
async fn an_analysis_with_another_title_goes_although_its_messages_are_the_same() -> TestResult {
    let world = World::create().await?;
    world.deliver(1, A, "Secret", &["Old"]).await?;
    world.analyse(1).await?;
    world.delete_archive(2, S).await?;

    world.deliver(3, A, "Notes", &["Old"]).await?;

    assert!(!world.holds("Secret").await?);
    assert_eq!(world.analyse(3).await?, 1);
    assert!(world.found("Notes").await?.is_some());
    world.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_repair_of_a_project_removes_the_deleted_text() -> TestResult {
    let world = World::create().await?;
    world.deliver_project(1, O, "Secret").await?;
    world.delete_archive(2, S).await?;
    world.deliver_project(3, A, "Old").await?;
    assert!(!world.holds("Secret").await?);
    world.assert_only_delivery(3).await?;
    world.database.cleanup().await?;
    Ok(())
}
