//! A tag restricts both legs of a search before their candidates are cut.

use ratatoskr_identifiers::{TenantRef, UserId};
use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::{
    SearchPage, SearchQuery, create_tag, hybrid_search_page, search_page, tag_analysis, tag_name,
};

use crate::{
    FIXTURE_MODEL, FIXTURE_PROVIDER, FixtureDocument, fixture_vector, hybrid_leg,
    project_embedded_row,
};

fn titles(page: &SearchPage) -> Vec<&str> {
    page.results.iter().map(|hit| hit.title.as_str()).collect()
}

/// More analyses than one leg may consider rank before the two tagged ones. One of these has the
/// word of the query and no near vector, the other has a near vector and not the word.
#[tokio::test]
async fn a_tagged_analysis_is_found_behind_many_better_ones()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let pool = database.database.pool();
    let tenant = TenantRef::of_user(UserId::new_v7());
    let mut documents = vec![
        ("Tagged word", "Alpha is named once here.", (1, 1.0), 9_000),
        ("Tagged meaning", "The first letter.", (0, 0.5), 9_001),
    ];
    // A page of 10 lets each leg consider 35 candidates.
    documents.extend((0..40).map(|_| ("Alpha alpha", "Alpha alpha.", (0, 1.0), 5)));
    let mut tenant_ref = String::new();
    for (title, lead, (axis, size), age_seconds) in documents {
        let row = project_embedded_row(
            &database,
            &FixtureDocument {
                tenant: &tenant,
                owner_context: "tag-owner",
                title,
                lead,
                body: "",
                age_seconds,
            },
            FIXTURE_PROVIDER,
            FIXTURE_MODEL,
            // A second axis keeps the near vector of the tagged one farther than the others.
            fixture_vector(&[(axis, size), (2, 1.0 - size)]),
        )
        .await?;
        tenant_ref = row.tenant_ref;
    }
    sqlx::query("update knowledge.analysis_outputs set accepted = true")
        .execute(pool)
        .await?;
    let tag = create_tag(pool, &tenant_ref, tag_name("old")?).await?;
    let tagged: Vec<uuid::Uuid> = sqlx::query_scalar(
        "select latest_output_id from knowledge.search_documents where title like 'Tagged%'",
    )
    .fetch_all(pool)
    .await?;
    for output in tagged {
        tag_analysis(pool, &tenant_ref, tag, output).await?;
    }

    let leg = hybrid_leg(&fixture_vector(&[(0, 1.0)]));
    let query = |text: &str| SearchQuery::new(&tenant_ref, text, 10, 0);
    let words = query("alpha")?.with_tag(tag);
    assert_eq!(titles(&search_page(pool, &words).await?), ["Tagged word"]);
    let mut both = titles(&hybrid_search_page(pool, &words, &leg).await?)
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    both.sort();
    assert_eq!(both, ["Tagged meaning", "Tagged word"]);
    assert_eq!(
        titles(&search_page(pool, &query("")?.with_tag(tag)).await?),
        ["Tagged word", "Tagged meaning"]
    );

    // A tag that another tenant asks for matches nothing, like a tag that does not exist.
    for (tenant, tag) in [
        ("user:stranger", tag),
        (tenant_ref.as_str(), uuid::Uuid::now_v7()),
    ] {
        for text in ["", "alpha"] {
            let query = SearchQuery::new(tenant, text, 10, 0)?.with_tag(tag);
            assert!(search_page(pool, &query).await?.results.is_empty());
            assert!(
                hybrid_search_page(pool, &query, &leg)
                    .await?
                    .results
                    .is_empty()
            );
        }
    }
    database.cleanup().await?;
    Ok(())
}
