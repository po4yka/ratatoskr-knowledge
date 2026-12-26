//! Which passages of a library a question gets.

mod questions_support;

use std::fmt::Write as _;

use questions_support::{
    Kind, OneVector, Outcome, Source, axis, index, library, noise, policy, questions,
    scripted_identity, store, tenant,
};
use ratatoskr_knowledge::test_support::TestDatabase;
use ratatoskr_knowledge::{
    FoundPassages, LibraryFamily, PassageFinder, PassageQuery, PassageSearch, SearchQuery,
    search_page,
};
use uuid::Uuid;

async fn index_scripted(
    database: &TestDatabase,
    tenant: &str,
    ids: (Uuid, Uuid),
    source: &Source,
    vector: impl Fn(&str) -> Vec<f32>,
) -> Outcome<()> {
    let identity = scripted_identity();
    index(
        database,
        tenant,
        ids,
        (source, policy()?),
        &identity,
        vector,
    )
    .await
}

fn finder(
    database: &TestDatabase,
    embeddings: Option<OneVector>,
) -> Outcome<PassageFinder<OneVector>> {
    let database = database.database.clone();
    Ok(PassageFinder::new(database, embeddings, policy()?))
}

fn ask(tenant: &str, question: &str) -> PassageQuery {
    PassageQuery {
        tenant_ref: tenant.to_owned(),
        question: question.to_owned(),
        families: Vec::new(),
    }
}

fn note(title: &str, paragraphs: &[&str]) -> Source {
    Source {
        family: LibraryFamily::Note,
        title: title.to_owned(),
        paragraphs: paragraphs.iter().map(|text| (*text).to_owned()).collect(),
    }
}

fn place(found: &FoundPassages, phrase: &str) -> Option<usize> {
    found
        .passages
        .iter()
        .position(|passage| passage.text.contains(phrase))
}

/// The measurement of the text ranking. A failure prints the place of every answer.
#[tokio::test]
async fn a_question_finds_the_passage_that_answers_it() -> Outcome<()> {
    let database = TestDatabase::create().await?;
    let tenant = tenant();
    for source in library()?.iter().chain(&noise(300)) {
        store(&database, &tenant, source).await?;
    }
    let finder = finder(&database, None)?;
    let (mut asked, mut first, mut found_at_all, mut entry_search) = (0, 0, 0, 0);
    let mut report = String::new();
    let (mut unanswerable, mut nothing) = (0, 0);
    for question in questions()? {
        let found = finder.find(&ask(&tenant, &question.text)).await?;
        assert_eq!(found.search, PassageSearch::Text);
        let place = question
            .phrase
            .as_deref()
            .and_then(|phrase| place(&found, phrase));
        writeln!(
            report,
            "{:<14} {:<14} place {place:?} of {}",
            format!("{:?}", question.kind),
            question.id,
            found.passages.len()
        )?;
        match question.kind {
            Kind::SameLanguage => {
                asked += 1;
                first += usize::from(place == Some(0));
                found_at_all += usize::from(place.is_some());
                let query = SearchQuery::new(&tenant, &question.text, 25, 0)?;
                let page = search_page(database.database.pool(), &query).await?;
                entry_search += usize::from(!page.results.is_empty());
            }
            Kind::NoAnswer => {
                unanswerable += 1;
                nothing += usize::from(found.passages.is_empty());
            }
            Kind::CrossLanguage | Kind::Attack => {}
        }
    }
    writeln!(
        report,
        "{found_at_all} of {asked} found, {first} at the first place; the entry search finds \
         something for {entry_search}; {nothing} of {unanswerable} without an answer need no model"
    )?;
    assert_eq!(found_at_all, asked, "{report}");
    assert!(first * 10 >= asked * 9, "{report}");
    assert!(entry_search < asked && nothing > 0, "{report}");
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn only_the_library_of_the_tenant_and_the_asked_families_are_searched() -> Outcome<()> {
    let database = TestDatabase::create().await?;
    let (owner, other) = (tenant(), tenant());
    let mine = note("Мёд", &["Липовый мёд собирают в июле."]);
    let theirs = note("Мёд", &["Липовый мёд соседа горчит."]);
    let page = Source {
        family: LibraryFamily::Article,
        ..note("Пасека", &["Липовый мёд темнеет к зиме."])
    };
    for (tenant, source) in [(&owner, &mine), (&owner, &page), (&other, &theirs)] {
        let ids = store(&database, tenant, source).await?;
        index_scripted(&database, tenant, ids, source, |_| axis(0)).await?;
    }
    // The vector of the question is near to every chunk of both tenants.
    for embeddings in [None, Some(OneVector(Some(axis(0))))] {
        let finder = finder(&database, embeddings)?;
        let mut query = ask(&owner, "Когда собирают липовый мёд?");
        let found = finder.find(&query).await?;
        assert_eq!(found.passages.len(), 2);
        assert_eq!(place(&found, "соседа"), None);
        query.families = vec![LibraryFamily::Article];
        let found = finder.find(&query).await?;
        assert_eq!(found.passages.len(), 1);
        assert_eq!(found.passages[0].family, LibraryFamily::Article);
        assert_eq!(found.passages[0].title, "Пасека");
    }
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn the_meaning_finds_what_no_word_does() -> Outcome<()> {
    let database = TestDatabase::create().await?;
    let tenant = tenant();
    let near = note("Violin", &["Loosen the bow after you play."]);
    let far = note("Kettle", &["Boil a litre of water."]);
    for (position, source) in [&near, &far].into_iter().enumerate() {
        let ids = store(&database, &tenant, source).await?;
        index_scripted(&database, &tenant, ids, source, |_| axis(position)).await?;
    }
    let query = ask(&tenant, "Как ухаживать за смычком?");

    let hybrid = finder(&database, Some(OneVector(Some(axis(0)))))?
        .find(&query)
        .await?;
    assert_eq!(hybrid.search, PassageSearch::Hybrid);
    assert_eq!(place(&hybrid, "Loosen the bow"), Some(0));
    // The other passage is unlike the question, so the model does not get it.
    assert_eq!(hybrid.passages.len(), 1);

    for embeddings in [
        None,
        Some(OneVector(None)),
        Some(OneVector(Some(vec![1.0; 3]))),
    ] {
        let found = finder(&database, embeddings)?.find(&query).await?;
        assert_eq!(found.search, PassageSearch::Text);
        assert_eq!(found.passages, []);
    }
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn both_rankings_cut_a_source_into_the_same_passages() -> Outcome<()> {
    let database = TestDatabase::create().await?;
    let tenant = tenant();
    let page = Source {
        family: LibraryFamily::Article,
        ..note(
            "Пасека",
            &["Пчёлы зимуют в омшанике.", "Липовый мёд собирают в июле."],
        )
    };
    let ids = store(&database, &tenant, &page).await?;
    index_scripted(&database, &tenant, ids, &page, |_| axis(0)).await?;
    let finder = finder(&database, Some(OneVector(Some(axis(0)))))?;

    let found = finder.find(&ask(&tenant, "липовый мёд")).await?;
    assert_eq!(found.passages.len(), 1);
    assert_eq!(
        found.passages[0].text,
        "Пчёлы зимуют в омшанике.\n\nЛиповый мёд собирают в июле."
    );
    assert_eq!(
        (
            found.passages[0].source_ref_id,
            found.passages[0].analysis_id
        ),
        ids
    );

    // An article has its first paragraph only in the lead, and a question can be about it.
    let found = finder.find(&ask(&tenant, "Где зимуют пчёлы?")).await?;
    assert_eq!(place(&found, "омшанике"), Some(0));
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_question_without_a_word_to_search_finds_nothing() -> Outcome<()> {
    let database = TestDatabase::create().await?;
    let tenant = tenant();
    store(&database, &tenant, &note("Мёд", &["Липовый мёд."])).await?;
    let finder = finder(&database, None)?;
    for question in ["и что?", "?!", "' \\ :* & | <->", "the"] {
        assert_eq!(finder.find(&ask(&tenant, question)).await?.passages, []);
    }
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn a_long_question_still_finds_the_one_rare_word() -> Outcome<()> {
    let database = TestDatabase::create().await?;
    let tenant = tenant();
    let honey = note("Мёд", &["Липовый мёд собирают в июле."]);
    for source in noise(50).iter().chain([&honey]) {
        store(&database, &tenant, source).await?;
    }
    let unknown: Vec<String> = (0..80).map(|n| format!("слово{n}")).collect();
    let question = format!("{} липовый", unknown.join(" "));
    let found = finder(&database, None)?
        .find(&ask(&tenant, &question))
        .await?;
    assert_eq!(place(&found, "Липовый мёд"), Some(0));
    database.cleanup().await?;
    Ok(())
}

#[tokio::test]
async fn many_long_sources_do_not_hide_a_short_one() -> Outcome<()> {
    let database = TestDatabase::create().await?;
    let tenant = tenant();
    let filler = "Здесь речь о другом деле. ".repeat(100);
    let long: Vec<String> = ["мёд", "липа", "июль", "сбор", "пасека"]
        .iter()
        .map(|word| format!("{filler}{word}."))
        .collect();
    let long: Vec<&str> = long.iter().map(String::as_str).collect();
    for number in 0..40 {
        let title = format!("Книга {number}");
        store(&database, &tenant, &note(&title, &long)).await?;
    }
    let short = note("Заметка", &["Сбор мёда на пасеке идёт две недели."]);
    store(&database, &tenant, &short).await?;
    let question = "Сколько длится сбор мёда с липы на пасеке в июле?";
    let found = finder(&database, None)?
        .find(&ask(&tenant, question))
        .await?;
    assert_eq!(place(&found, "две недели"), Some(0));
    database.cleanup().await?;
    Ok(())
}
