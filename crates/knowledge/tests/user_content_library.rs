//! Tags and collections as a library: they are listed in pages, renamed and removed.

use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::{
    CollectionTarget, ReadState, UserContentError, UserContentPage, add_collection_item,
    create_collection, create_tag, delete_collection, delete_tag, list_collection_items,
    list_collections, list_tags, move_collection_item, remove_collection_item, rename_collection,
    rename_tag, set_read_state, tag_analysis, tag_name, untag_analysis,
};
use sqlx::PgPool;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const OWNER: &str = "user:library";
const STRANGER: &str = "user:stranger";

fn page() -> TestResult<UserContentPage> {
    Ok(UserContentPage::new(100, 0)?)
}

/// An accepted analysis that is the searchable head of its source.
async fn seed(pool: &PgPool, tenant: &str, title: &str) -> TestResult<Uuid> {
    let (source, document) = (Uuid::now_v7(), Uuid::now_v7());
    sqlx::query(
        "insert into knowledge.source_refs (source_ref_id, tenant_ref, owner_context,
             source_document_id, content_digest_algorithm, content_digest_hex, source_blob)
         values ($1, $2, 'test-owner', $3, 'sha256', $4, '{}'::jsonb)",
    )
    .bind(source)
    .bind(tenant)
    .bind(document.to_string())
    .bind("a".repeat(64))
    .execute(pool)
    .await?;
    let run = Uuid::now_v7();
    sqlx::query(
        "insert into knowledge.analysis_runs (run_id, source_ref_id, contract_version,
             prompt_version, context_builder_version, model_policy, state)
         values ($1, $2, 'test', 'test', 'test', 'test', 'completed')",
    )
    .bind(run)
    .bind(source)
    .execute(pool)
    .await?;
    let output = Uuid::now_v7();
    sqlx::query(
        "insert into knowledge.analysis_outputs (output_id, run_id, result, raw_response,
             document, accepted)
         values ($1, $2, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, true)",
    )
    .bind(output)
    .bind(run)
    .execute(pool)
    .await?;
    sqlx::query(
        "insert into knowledge.search_documents (search_document_id, source_ref_id,
             latest_output_id, tenant_ref, owner_context, document_id, title, lead, body,
             updated_at)
         values ($1, $2, $3, $4, 'test-owner', $5, $6, '', '', now())",
    )
    .bind(Uuid::now_v7())
    .bind(source)
    .bind(output)
    .bind(tenant)
    .bind(document)
    .bind(title)
    .execute(pool)
    .await?;
    Ok(output)
}

/// The analyses of a collection with their positions.
async fn order(pool: &PgPool, collection: Uuid) -> TestResult<Vec<(u32, Option<Uuid>)>> {
    Ok(list_collection_items(pool, OWNER, collection, page()?)
        .await?
        .items
        .into_iter()
        .map(|item| (item.position, item.analysis_id))
        .collect())
}

fn dense(ids: &[Uuid]) -> Vec<(u32, Option<Uuid>)> {
    (0..).zip(ids.iter().copied().map(Some)).collect()
}

async fn analyses(pool: &PgPool) -> TestResult<i64> {
    Ok(
        sqlx::query_scalar("select count(*) from knowledge.analysis_outputs")
            .fetch_one(pool)
            .await?,
    )
}

#[tokio::test]
async fn tags_are_listed_with_counts_in_pages_and_removed_without_their_analyses() -> TestResult {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let (first, second) = (
        seed(pool, OWNER, "One").await?,
        seed(pool, OWNER, "Two").await?,
    );
    let zebra = create_tag(pool, OWNER, tag_name("zebra")?).await?;
    let apple = create_tag(pool, OWNER, tag_name("Apple")?).await?;
    create_tag(pool, STRANGER, tag_name("foreign")?).await?;
    tag_analysis(pool, OWNER, zebra, first).await?;
    tag_analysis(pool, OWNER, zebra, second).await?;

    let listed = list_tags(pool, OWNER, page()?).await?;
    assert!(!listed.has_more);
    let rows: Vec<_> = listed
        .items
        .iter()
        .map(|tag| (tag.tag_id, tag.name.as_str(), tag.item_count))
        .collect();
    assert_eq!(rows, [(apple, "Apple", 0), (zebra, "zebra", 2)]);
    let one = list_tags(pool, OWNER, UserContentPage::new(1, 1)?).await?;
    assert_eq!((one.items.len(), one.has_more), (1, false));
    assert!(
        list_tags(pool, OWNER, UserContentPage::new(1, 0)?)
            .await?
            .has_more
    );

    untag_analysis(pool, OWNER, zebra, first).await?;
    assert!(matches!(
        untag_analysis(pool, OWNER, zebra, first).await,
        Err(UserContentError::NotFound)
    ));
    assert_eq!(
        list_tags(pool, OWNER, page()?).await?.items[1].item_count,
        1
    );
    delete_tag(pool, OWNER, zebra).await?;
    assert_eq!(list_tags(pool, OWNER, page()?).await?.items.len(), 1);
    assert_eq!(analyses(pool).await?, 2);
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_rename_to_a_used_name_is_a_conflict() -> TestResult {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let tag = create_tag(pool, OWNER, tag_name("old")?).await?;
    create_tag(pool, OWNER, tag_name("used")?).await?;
    assert!(matches!(
        rename_tag(pool, OWNER, tag, tag_name("USED")?).await,
        Err(UserContentError::Conflict)
    ));
    rename_tag(pool, OWNER, tag, tag_name("Old")?).await?;
    assert_eq!(list_tags(pool, OWNER, page()?).await?.items[0].name, "Old");

    let collection = create_collection(pool, OWNER, "Чтение").await?;
    let other = create_collection(pool, OWNER, "Work").await?;
    for name in ["чтение", " ЧТЕНИЕ "] {
        assert!(matches!(
            rename_collection(pool, OWNER, other, name).await,
            Err(UserContentError::Conflict)
        ));
        assert!(matches!(
            create_collection(pool, OWNER, name).await,
            Err(UserContentError::Conflict)
        ));
    }
    create_collection(pool, STRANGER, "Чтение").await?;
    rename_collection(pool, OWNER, collection, "Позже").await?;
    // The renamed collection was changed last, so it is the first.
    let names: Vec<_> = list_collections(pool, OWNER, page()?)
        .await?
        .items
        .into_iter()
        .map(|collection| collection.name)
        .collect();
    assert_eq!(names, ["Позже", "Work"]);
    assert!(matches!(
        rename_collection(pool, OWNER, collection, "nul\0").await,
        Err(UserContentError::Invalid)
    ));
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn another_tenant_cannot_change_or_see_anything() -> TestResult {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let output = seed(pool, OWNER, "One").await?;
    let target = CollectionTarget::Analysis(output);
    let tag = create_tag(pool, OWNER, tag_name("mine")?).await?;
    tag_analysis(pool, OWNER, tag, output).await?;
    let collection = create_collection(pool, OWNER, "Mine").await?;
    add_collection_item(pool, OWNER, collection, target, None).await?;

    for (tag, collection) in [(tag, collection), (Uuid::now_v7(), Uuid::now_v7())] {
        for refused in [
            rename_tag(pool, STRANGER, tag, tag_name("theirs")?).await,
            delete_tag(pool, STRANGER, tag).await,
            untag_analysis(pool, STRANGER, tag, output).await,
            rename_collection(pool, STRANGER, collection, "Theirs").await,
            delete_collection(pool, STRANGER, collection).await,
            remove_collection_item(pool, STRANGER, collection, target).await,
            list_collection_items(pool, STRANGER, collection, page()?)
                .await
                .map(|_| ()),
        ] {
            assert!(matches!(refused, Err(UserContentError::NotFound)));
        }
    }
    assert!(list_tags(pool, STRANGER, page()?).await?.items.is_empty());
    assert!(
        list_collections(pool, STRANGER, page()?)
            .await?
            .items
            .is_empty()
    );
    assert_eq!(
        list_tags(pool, OWNER, page()?).await?.items[0].item_count,
        1
    );
    assert_eq!(order(pool, collection).await?, dense(&[output]));
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn the_items_of_a_collection_are_paged_and_a_deletion_keeps_the_analyses() -> TestResult {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let collection = create_collection(pool, OWNER, "Reading").await?;
    let mut outputs = Vec::new();
    for title in ["One", "Two", "Three"] {
        let output = seed(pool, OWNER, title).await?;
        add_collection_item(
            pool,
            OWNER,
            collection,
            CollectionTarget::Analysis(output),
            None,
        )
        .await?;
        outputs.push(output);
    }
    set_read_state(pool, OWNER, outputs[1], ReadState::Read).await?;

    let listed =
        list_collection_items(pool, OWNER, collection, UserContentPage::new(1, 1)?).await?;
    assert!(listed.has_more);
    let document: String = sqlx::query_scalar(
        "select document_id::text from knowledge.search_documents where latest_output_id = $1",
    )
    .bind(outputs[1])
    .fetch_one(pool)
    .await?;
    assert_eq!(
        serde_json::to_value(&listed.items)?,
        serde_json::json!([{
            "position": 1,
            "target": {"Analysis": outputs[1]},
            "analysis_id": outputs[1],
            "document_id": document,
            "title": "Two",
            "read_state": "read",
        }])
    );
    let summary = &list_collections(pool, OWNER, page()?).await?.items[0];
    assert_eq!((summary.collection_id, summary.item_count), (collection, 3));

    delete_collection(pool, OWNER, collection).await?;
    assert!(
        list_collections(pool, OWNER, page()?)
            .await?
            .items
            .is_empty()
    );
    assert_eq!(analyses(pool).await?, 3);
    database.cleanup().await?;
    Ok(())
}

/// A deleted analysis takes its item with it, and the collection stays usable.
#[tokio::test]
async fn positions_stay_dense_after_a_removal_and_after_a_deleted_analysis() -> TestResult {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let collection = create_collection(pool, OWNER, "Reading").await?;
    let mut ids = Vec::new();
    for title in ["a", "b", "c", "d", "e"] {
        let output = seed(pool, OWNER, title).await?;
        add_collection_item(
            pool,
            OWNER,
            collection,
            CollectionTarget::Analysis(output),
            None,
        )
        .await?;
        ids.push(output);
    }
    remove_collection_item(pool, OWNER, collection, CollectionTarget::Analysis(ids[1])).await?;
    ids.remove(1);
    assert_eq!(order(pool, collection).await?, dense(&ids));

    sqlx::query("delete from knowledge.search_documents where latest_output_id = $1")
        .bind(ids[1])
        .execute(pool)
        .await?;
    sqlx::query("delete from knowledge.analysis_outputs where output_id = $1")
        .bind(ids[1])
        .execute(pool)
        .await?;
    ids.remove(1);
    assert_eq!(order(pool, collection).await?, dense(&ids));
    let added = seed(pool, OWNER, "f").await?;
    add_collection_item(
        pool,
        OWNER,
        collection,
        CollectionTarget::Analysis(added),
        None,
    )
    .await?;
    ids.push(added);
    assert_eq!(order(pool, collection).await?, dense(&ids));
    move_collection_item(
        pool,
        OWNER,
        collection,
        CollectionTarget::Analysis(added),
        1,
    )
    .await?;
    let expected = [ids[0], added, ids[1], ids[2]];
    assert_eq!(order(pool, collection).await?, dense(&expected));
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_moves_and_removals_keep_every_position_once() -> TestResult {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let collection = create_collection(pool, OWNER, "Reading").await?;
    let mut ids = Vec::new();
    for number in 0..8 {
        let output = seed(pool, OWNER, &number.to_string()).await?;
        add_collection_item(
            pool,
            OWNER,
            collection,
            CollectionTarget::Analysis(output),
            None,
        )
        .await?;
        ids.push(output);
    }
    let target = |index: usize| CollectionTarget::Analysis(ids[index]);
    let (one, two, three, four) = tokio::join!(
        move_collection_item(pool, OWNER, collection, target(0), 5),
        move_collection_item(pool, OWNER, collection, target(6), 1),
        remove_collection_item(pool, OWNER, collection, target(3)),
        move_collection_item(pool, OWNER, collection, target(7), 0),
    );
    one?;
    two?;
    three?;
    four?;
    let positions: Vec<i32> = sqlx::query_scalar(
        "select position from knowledge.collection_items where collection_id = $1 order by 1",
    )
    .bind(collection)
    .fetch_all(pool)
    .await?;
    assert_eq!(positions, (0..7).collect::<Vec<i32>>());
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn an_analysis_has_a_bounded_number_of_tags() -> TestResult {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let output = seed(pool, OWNER, "One").await?;
    let mut tags = Vec::new();
    for number in 0..101 {
        tags.push(create_tag(pool, OWNER, tag_name(&format!("tag {number}"))?).await?);
    }
    for tag in &tags[..100] {
        tag_analysis(pool, OWNER, *tag, output).await?;
    }
    assert!(matches!(
        tag_analysis(pool, OWNER, tags[100], output).await,
        Err(UserContentError::Conflict)
    ));
    tag_analysis(pool, OWNER, tags[0], output).await?;
    database.cleanup().await?;
    Ok(())
}
