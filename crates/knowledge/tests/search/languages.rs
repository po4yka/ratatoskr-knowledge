//! One query finds Russian and English text by another form of its words.

use ratatoskr_identifiers::{TenantRef, UserId};
use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::{
    EmbeddingResponse, HybridRetriever, RankingPath, SearchPage, SearchQuery, search_page,
};

use crate::search_support::{fixed_provider, project_row};

/// The page of the text path and of the hybrid path; without vectors both are the same matches.
async fn both_paths(
    database: &TestDatabase,
    tenant: &str,
    text: &str,
) -> Result<[SearchPage; 2], Box<dyn std::error::Error>> {
    let query = SearchQuery::new(tenant, text, 10, 0)?;
    let mut vector = vec![0.0; 1536];
    vector[0] = 1.0;
    let retriever = HybridRetriever::new(fixed_provider(Ok(EmbeddingResponse {
        vectors: vec![vector],
        input_tokens: 1,
    })));
    let (hybrid, path) = retriever.page(database.database.pool(), &query).await?;
    assert_eq!(path, RankingPath::Hybrid);
    Ok([search_page(database.database.pool(), &query).await?, hybrid])
}

fn titles(page: &SearchPage) -> Vec<&str> {
    page.results.iter().map(|hit| hit.title.as_str()).collect()
}

#[tokio::test]
async fn russian_and_english_are_found_by_another_word_form()
-> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let tenant = TenantRef::of_user(UserId::new_v7());
    let rows = [
        (
            "Переезд",
            "Кошки переехали в новую квартиру.",
            "Компилятор Rust проверил программы.",
        ),
        ("Город", "Дома, ёлки и улицы.", "Рядом стоит школа."),
        (
            "Compiler notes",
            "The compilers were running tests.",
            "Nothing else.",
        ),
    ];
    let mut tenant_ref = String::new();
    for (title, lead, body) in rows {
        tenant_ref = project_row(&database, &tenant, "owner", title, lead, body, 10).await?;
    }
    for (query, title, marked) in [
        ("кошка", "Переезд", "<b>Кошки</b>"),
        ("квартирами", "Переезд", "<b>квартиру</b>"),
        ("НОВЫЕ КВАРТИРЫ", "Переезд", "<b>новую</b> <b>квартиру</b>"),
        (
            "\"новая квартира\"",
            "Переезд",
            "<b>новую</b> <b>квартиру</b>",
        ),
        ("программа rust", "Переезд", "<b>программы</b>"),
        ("школы", "Город", "<b>школа</b>"),
        ("елка", "Город", "<b>ёлки</b>"),
        ("compiler runs", "Compiler notes", "<b>running</b>"),
        ("the test", "Compiler notes", "<b>tests</b>"),
    ] {
        for page in both_paths(&database, &tenant_ref, query).await? {
            assert_eq!(titles(&page), [title], "{query}");
            let hit = &page.results[0];
            let snippet = hit.snippet.as_deref().ok_or("no snippet")?;
            assert!(snippet.contains(marked), "{query}: {snippet}");
            assert!(hit.rank.is_some_and(|rank| rank > 0.0), "{query}");
        }
    }
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_russian_title_match_outranks_a_body_match() -> Result<(), Box<dyn std::error::Error>> {
    let database = TestDatabase::create().await?;
    let tenant = TenantRef::of_user(UserId::new_v7());
    project_row(
        &database,
        &tenant,
        "owner",
        "Заметка",
        "Разное.",
        "О погоде.",
        10,
    )
    .await?;
    let tenant_ref = project_row(
        &database,
        &tenant,
        "owner",
        "Погода",
        "Разное.",
        "Прочее.",
        20,
    )
    .await?;
    for page in both_paths(&database, &tenant_ref, "погоды").await? {
        assert_eq!(titles(&page), ["Погода", "Заметка"]);
    }
    database.cleanup().await?;
    Ok(())
}
