//! The tags, the favorite and the collection places of an archived conversation or project whose
//! analyses a deletion removed wait for its next analysis.

use std::time::Duration;

use ratatoskr_knowledge::{
    BlobStore, CollectionTarget, DeletionScope, SourceInboxAdmission, UserContentPage,
    add_collection_item, create_collection, create_tag, delete_collection, delete_tag,
    delete_tenant, list_collection_items, list_collections, list_tags, merge_tags,
    move_collection_item, read_analysis, remove_collection_item, set_favorite, tag_analysis,
    tag_name, verify_scope_empty,
};
use uuid::Uuid;

mod archive_world;

use archive_world::*;

const STRANGER: &str = "user:018f0000-0000-7000-8000-000000000006";
/// Other conversations of the owner, with the word that finds each.
const OTHERS: [(&str, &str); 2] = [
    ("018f0000-0000-7000-8000-000000000501", "Alpha"),
    ("018f0000-0000-7000-8000-000000000502", "Omega"),
];
const WEEK: Duration = Duration::from_hours(8 * 24);

/// What the user keeps on one analysis.
struct Kept {
    tag: Uuid,
    list: Uuid,
}

/// Tags the analysis, makes it a favorite and puts it into a collection of its own.
async fn keep(world: &World, analysis: Uuid) -> TestResult<Kept> {
    let tag = create_tag(world.pool(), world.owner, tag_name("kept")?).await?;
    tag_analysis(world.pool(), world.owner, tag, analysis).await?;
    set_favorite(world.pool(), world.owner, analysis, true).await?;
    let list = create_collection(world.pool(), world.owner, "List").await?;
    add(world, list, analysis, None).await?;
    Ok(Kept { tag, list })
}

async fn add(world: &World, list: Uuid, analysis: Uuid, position: Option<u32>) -> TestResult {
    let target = CollectionTarget::Analysis(analysis);
    add_collection_item(world.pool(), world.owner, list, target, position).await?;
    Ok(())
}

/// Two more conversations of the owner with their analyses.
async fn others(world: &mut World) -> TestResult<[Uuid; 2]> {
    let mut found = [Uuid::nil(); 2];
    for ((conversation, word), (order, slot)) in
        OTHERS.into_iter().zip([90, 91].into_iter().zip(&mut found))
    {
        world.conversation = conversation;
        world.deliver(order, LATER, word, &[word]).await?;
        world.analyse(order).await?;
        *slot = world.found(word).await?.ok_or("not shown")?;
    }
    world.conversation = CONVERSATION;
    Ok(found)
}

/// The analyses that a collection lists. Its counts and positions have to agree with the list.
async fn items(world: &World, list: Uuid) -> TestResult<Vec<Uuid>> {
    let page = UserContentPage::new(100, 0)?;
    let shown = list_collection_items(world.pool(), world.owner, list, page).await?;
    let ids: Vec<Uuid> = shown
        .items
        .iter()
        .filter_map(|item| item.analysis_id)
        .collect();
    assert_eq!(ids.len(), shown.items.len());
    assert_eq!(usize::try_from(shown.item_count)?, ids.len());
    assert!(!shown.has_more);
    for (index, item) in shown.items.iter().enumerate() {
        assert_eq!(usize::try_from(item.position)?, index);
    }
    let lists = list_collections(world.pool(), world.owner, page).await?;
    let summary = lists.items.iter().find(|entry| entry.collection_id == list);
    assert_eq!(
        summary.map(|entry| entry.item_count),
        Some(shown.item_count)
    );
    Ok(ids)
}

/// The number of tags and the favorite of an analysis.
async fn labels(world: &World, analysis: Uuid) -> TestResult<(usize, bool)> {
    let view = read_analysis(&world.database.database, world.owner, analysis).await?;
    Ok((view.tags.len(), view.favorite))
}

/// The rows that wait, places included.
async fn waiting(world: &World) -> TestResult<i64> {
    world
        .count(
            "select (select count(*) from knowledge.waiting_sources)
                  + (select count(*) from knowledge.waiting_taggings)
                  + (select count(*) from knowledge.collection_items
                     where waiting_source_id is not null)",
        )
        .await
}

/// The deleted text is in the analysis of O, which only the repair removes.
async fn shown_from_another_archive(world: &World) -> TestResult<Uuid> {
    world.deliver(1, O, "Secret", &["Secret"]).await?;
    world.analyse(1).await?;
    Ok(world.found("Secret").await?.ok_or("not shown")?)
}

/// Search shows the analysis of the archive that is deleted.
async fn shown_from_the_deleted_archive(world: &World) -> TestResult<Uuid> {
    world.deliver(1, S, "Secret", &["Secret"]).await?;
    world.analyse(1).await?;
    Ok(world.found("Secret").await?.ok_or("not shown")?)
}

#[tokio::test]
async fn what_the_user_keeps_waits_for_the_analysis_of_the_repair() -> TestResult {
    let mut world = World::create().await?;
    let [before, after] = others(&mut world).await?;
    let secret = shown_from_another_archive(&world).await?;
    let kept = keep(&world, secret).await?;
    add(&world, kept.list, before, Some(0)).await?;
    add(&world, kept.list, after, None).await?;
    assert_eq!(items(&world, kept.list).await?, [before, secret, after]);
    world.delete_archive(2, S).await?;

    world.deliver(3, A, "Notes", &["Old"]).await?;

    // Nothing shows what waits, and it holds nothing of the text.
    assert!(!world.holds("Secret").await?);
    assert_eq!(items(&world, kept.list).await?, [before, after]);
    let page = UserContentPage::new(100, 0)?;
    let tags = list_tags(world.pool(), OWNER, page).await?;
    assert_eq!(tags.items.first().map(|tag| tag.item_count), Some(0));
    assert_eq!(waiting(&world).await?, 3);

    assert_eq!(
        world.deliver(3, A, "Notes", &["Old"]).await?,
        SourceInboxAdmission::Duplicate
    );
    world.delete_archive(2, S).await?;
    assert_eq!(waiting(&world).await?, 3, "a redelivery changes nothing");

    world.analyse(3).await?;
    let new = world.found("Old").await?.ok_or("not shown")?;
    assert_eq!(labels(&world, new).await?, (1, true));
    assert_eq!(items(&world, kept.list).await?, [before, new, after]);
    let tags = list_tags(world.pool(), OWNER, page).await?;
    assert_eq!(tags.items.first().map(|tag| tag.item_count), Some(1));
    assert_eq!(waiting(&world).await?, 0);
    world.database.cleanup().await?;
    Ok(())
}

/// The tombstone took the analysis already. The repair comes after it.
#[tokio::test]
async fn what_the_user_keeps_waits_when_the_tombstone_took_the_analysis() -> TestResult {
    let world = World::create().await?;
    let secret = shown_from_the_deleted_archive(&world).await?;
    let kept = keep(&world, secret).await?;

    world.delete_archive(2, S).await?;

    assert!(!world.holds("Secret").await?);
    assert_eq!(items(&world, kept.list).await?, Vec::<Uuid>::new());
    world.deliver(3, A, "Notes", &["Old"]).await?;
    world.analyse(3).await?;
    let new = world.found("Old").await?.ok_or("not shown")?;
    assert_eq!(labels(&world, new).await?, (1, true));
    assert_eq!(items(&world, kept.list).await?, [new]);
    assert_eq!(waiting(&world).await?, 0);
    world.database.cleanup().await?;
    Ok(())
}

/// The repair needs no new analysis, because an earlier one says the same. Search shows it again.
#[tokio::test]
async fn an_earlier_analysis_that_answers_again_takes_what_waited() -> TestResult {
    let world = World::create().await?;
    world.deliver(1, A, "Notes", &["Old"]).await?;
    world.analyse(1).await?;
    let old = world.found("Old").await?.ok_or("not shown")?;
    world.deliver(2, S, "Notes", &["Old", "Secret"]).await?;
    world.analyse(2).await?;
    let secret = world.found("Secret").await?.ok_or("not shown")?;
    let kept = keep(&world, secret).await?;
    world.delete_archive(3, S).await?;

    world.deliver(4, A, "Notes", &["Old"]).await?;

    assert_eq!(world.analyse(4).await?, 0);
    assert_eq!(world.found("Old").await?, Some(old));
    assert_eq!(labels(&world, old).await?, (1, true));
    assert_eq!(items(&world, kept.list).await?, [old]);
    assert_eq!(waiting(&world).await?, 0);
    world.database.cleanup().await?;
    Ok(())
}

/// The repair was analysed before the tombstone, and the user put a label on the older analysis
/// after that. Search shows the new analysis already, so nothing has to wait.
#[tokio::test]
async fn an_analysis_that_search_shows_takes_the_labels_at_the_tombstone() -> TestResult {
    let world = World::create().await?;
    let secret = shown_from_the_deleted_archive(&world).await?;
    world.deliver(3, A, "Notes", &["Old"]).await?;
    world.analyse(3).await?;
    let new = world.found("Old").await?.ok_or("not shown")?;
    let kept = keep(&world, secret).await?;
    add(&world, kept.list, new, Some(0)).await?;

    world.delete_archive(2, S).await?;

    assert_eq!(world.found("Old").await?, Some(new));
    assert_eq!(labels(&world, new).await?, (1, true));
    assert_eq!(items(&world, kept.list).await?, [new], "it has one place");
    assert_eq!(waiting(&world).await?, 0);
    world.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_failed_analysis_leaves_the_labels_to_the_next_one() -> TestResult {
    let world = World::create().await?;
    let secret = shown_from_another_archive(&world).await?;
    let kept = keep(&world, secret).await?;
    world.delete_archive(2, S).await?;
    world.deliver(3, A, "Notes", &["Old"]).await?;
    world.fail_to_analyse(3).await?;
    sqlx::query("update knowledge.waiting_sources set waiting_since = now() - interval '1 year'")
        .execute(world.pool())
        .await?;
    world.inbox().delete_old(WEEK, 10).await?;
    assert_eq!(waiting(&world).await?, 3, "the conversation is there");

    world.deliver(4, LATER, "Notes", &["Old", "Later"]).await?;
    world.analyse(4).await?;

    let new = world.found("Later").await?.ok_or("not shown")?;
    assert_eq!(labels(&world, new).await?, (1, true));
    assert_eq!(items(&world, kept.list).await?, [new]);
    world.database.cleanup().await?;
    Ok(())
}

/// No repair brings the conversation back.
#[tokio::test]
async fn nothing_waits_longer_than_a_repair_can_be_late() -> TestResult {
    let world = World::create().await?;
    let secret = shown_from_the_deleted_archive(&world).await?;
    keep(&world, secret).await?;
    world.delete_archive(2, S).await?;
    assert_eq!(world.inbox().delete_old(WEEK, 10).await?, 0);
    assert_eq!(waiting(&world).await?, 3);

    sqlx::query("update knowledge.waiting_sources set waiting_since = now() - interval '9 days'")
        .execute(world.pool())
        .await?;

    assert_eq!(world.inbox().delete_old(WEEK, 10).await?, 1);
    assert_eq!(waiting(&world).await?, 0);
    world.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn the_deletion_of_the_conversation_or_of_the_tenant_takes_what_waits() -> TestResult {
    let world = World::create().await?;
    let secret = shown_from_another_archive(&world).await?;
    keep(&world, secret).await?;
    world.delete_archive(2, S).await?;
    world.deliver(3, A, "Notes", &["Old"]).await?;
    assert_eq!(waiting(&world).await?, 3);
    world.delete_conversation(4, A).await?;
    assert_eq!(waiting(&world).await?, 0);
    world.database.cleanup().await?;

    let world = World::create().await?;
    let secret = shown_from_the_deleted_archive(&world).await?;
    keep(&world, secret).await?;
    world.delete_archive(2, S).await?;
    let scope = DeletionScope::Tenant {
        tenant_ref: OWNER.to_owned(),
    };
    let database = &world.database.database;
    assert!(verify_scope_empty(database, &scope).await.is_err());
    let root = ratatoskr_knowledge::test_support::TemporaryBlobRoot::create().await?;
    let blobs = BlobStore::new(root.path(), 65_536);
    let receipt = delete_tenant(database, &blobs, OWNER).await?;
    assert_eq!(receipt.counts.waiting_sources, 1);
    assert_eq!(waiting(&world).await?, 0);
    world.database.cleanup().await?;
    Ok(())
}

/// Two tenants have the same conversation id, and the labels of both wait at the same time.
#[tokio::test]
async fn a_tenant_never_gets_the_labels_of_another() -> TestResult {
    let mut world = World::create().await?;
    let secret = shown_from_the_deleted_archive(&world).await?;
    let own = keep(&world, secret).await?;
    world.delete_archive(2, S).await?;

    world.owner = STRANGER;
    world.deliver(11, S, "Secret", &["Secret"]).await?;
    world.analyse(11).await?;
    let secret = world.found("Secret").await?.ok_or("not shown")?;
    assert_eq!(labels(&world, secret).await?, (0, false));
    let foreign = keep(&world, secret).await?;
    world.delete_archive(12, S).await?;
    assert_eq!(waiting(&world).await?, 6);
    world.deliver(13, A, "Notes", &["Old"]).await?;
    world.analyse(13).await?;
    let new = world.found("Old").await?.ok_or("not shown")?;
    assert_eq!(labels(&world, new).await?, (1, true));
    assert_eq!(items(&world, foreign.list).await?, [new]);
    assert_eq!(waiting(&world).await?, 3, "those of the owner still wait");
    world.delete_conversation(14, A).await?;
    assert_eq!(waiting(&world).await?, 3);

    world.owner = OWNER;
    world.deliver(3, A, "Notes", &["Old"]).await?;
    world.analyse(3).await?;
    let new = world.found("Old").await?.ok_or("not shown")?;
    assert_eq!(labels(&world, new).await?, (1, true));
    assert_eq!(items(&world, own.list).await?, [new]);
    world.database.cleanup().await?;
    Ok(())
}

/// The labels waited for a long analysis when the user deleted the next archive too.
#[tokio::test]
async fn the_time_counts_from_the_last_deletion() -> TestResult {
    let world = World::create().await?;
    let secret = shown_from_the_deleted_archive(&world).await?;
    keep(&world, secret).await?;
    world.delete_archive(2, S).await?;
    world.deliver(3, O, "Notes", &["Old"]).await?;
    sqlx::query("update knowledge.waiting_sources set waiting_since = now() - interval '9 days'")
        .execute(world.pool())
        .await?;

    world.delete_archive(4, O).await?;

    assert_eq!(world.inbox().delete_old(WEEK, 10).await?, 0);
    assert_eq!(waiting(&world).await?, 3, "the repair can still come");
    world.database.cleanup().await?;
    Ok(())
}

/// Only the labels of the owner are left when the owner deletes the conversation.
#[tokio::test]
async fn a_conversation_that_only_waits_belongs_to_its_owner() -> TestResult {
    let mut world = World::create().await?;
    let secret = shown_from_the_deleted_archive(&world).await?;
    keep(&world, secret).await?;
    world.delete_archive(2, S).await?;
    world.owner = STRANGER;
    world.deliver(11, A, "Notes", &["Old"]).await?;
    world.analyse(11).await?;

    world.owner = OWNER;
    world.delete_conversation(3, A).await?;

    assert_eq!(waiting(&world).await?, 0);
    world.database.cleanup().await?;
    Ok(())
}

/// A change of a collection names the places that its list shows. The place that waits keeps its
/// order between its neighbours.
#[tokio::test]
async fn a_collection_can_change_while_a_place_waits() -> TestResult {
    let mut world = World::create().await?;
    let [before, after] = others(&mut world).await?;
    let secret = shown_from_the_deleted_archive(&world).await?;
    let kept = keep(&world, secret).await?;
    add(&world, kept.list, before, Some(0)).await?;
    world.delete_archive(2, S).await?;
    assert_eq!(items(&world, kept.list).await?, [before]);

    // before, (waits), after
    let refused = CollectionTarget::Analysis(after);
    assert!(
        add_collection_item(world.pool(), OWNER, kept.list, refused, Some(2))
            .await
            .is_err(),
        "the list has one place"
    );
    add(&world, kept.list, after, Some(1)).await?;
    assert_eq!(items(&world, kept.list).await?, [before, after]);
    // (waits), after, before
    let moved = CollectionTarget::Analysis(before);
    move_collection_item(world.pool(), OWNER, kept.list, moved, 1).await?;
    assert_eq!(items(&world, kept.list).await?, [after, before]);
    assert!(
        move_collection_item(world.pool(), OWNER, kept.list, moved, 2)
            .await
            .is_err()
    );
    // (waits), before, after
    move_collection_item(world.pool(), OWNER, kept.list, moved, 0).await?;
    assert_eq!(items(&world, kept.list).await?, [before, after]);
    // (waits), after
    remove_collection_item(world.pool(), OWNER, kept.list, moved).await?;
    assert_eq!(items(&world, kept.list).await?, [after]);

    world.deliver(3, A, "Notes", &["Old"]).await?;
    world.analyse(3).await?;
    let new = world.found("Old").await?.ok_or("not shown")?;
    assert_eq!(items(&world, kept.list).await?, [new, after]);
    world.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_deleted_tag_or_collection_does_not_come_back_and_a_merged_tag_does() -> TestResult {
    let world = World::create().await?;
    let secret = shown_from_the_deleted_archive(&world).await?;
    let kept = keep(&world, secret).await?;
    let gone = create_tag(world.pool(), OWNER, tag_name("gone")?).await?;
    tag_analysis(world.pool(), OWNER, gone, secret).await?;
    let into = create_tag(world.pool(), OWNER, tag_name("into")?).await?;
    world.delete_archive(2, S).await?;

    delete_tag(world.pool(), OWNER, gone).await?;
    merge_tags(world.pool(), OWNER, kept.tag, into).await?;
    delete_collection(world.pool(), OWNER, kept.list).await?;

    world.deliver(3, A, "Notes", &["Old"]).await?;
    world.analyse(3).await?;
    let new = world.found("Old").await?.ok_or("not shown")?;
    let view = read_analysis(&world.database.database, OWNER, new).await?;
    let tags: Vec<_> = view.tags.iter().map(|tag| tag.tag_id).collect();
    assert_eq!(tags, [into]);
    assert!(view.favorite);
    assert_eq!(
        world
            .count("select count(*) from knowledge.collection_items")
            .await?,
        0
    );
    world.database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn what_the_user_keeps_on_a_project_waits_too() -> TestResult {
    let world = World::create().await?;
    world.deliver_project(1, O, "Secret").await?;
    world.analyse_project(1).await?;
    let secret = world.found("Secret").await?.ok_or("not shown")?;
    let kept = keep(&world, secret).await?;
    world.delete_archive(2, S).await?;
    world.deliver_project(3, A, "Notes").await?;
    assert!(!world.holds("Secret").await?);
    assert_eq!(items(&world, kept.list).await?, Vec::<Uuid>::new());

    world.analyse_project(3).await?;

    let new = world.found("Notes").await?.ok_or("not shown")?;
    assert_eq!(labels(&world, new).await?, (1, true));
    assert_eq!(items(&world, kept.list).await?, [new]);
    world.database.cleanup().await?;
    Ok(())
}
