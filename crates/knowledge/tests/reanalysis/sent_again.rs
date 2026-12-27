//! An article or a post that the user sends again after its analysis failed for good.

use ratatoskr_knowledge::DocumentIntakeOutcome;
use serde_json::json;

use crate::world::{TestResult, World, answers, article_answer, operation, post_answer};

/// The failed analysis is not the last word: a new send of the user gets a new run. A redelivery of
/// either send, and a fact that nobody waits for, get none.
#[tokio::test]
async fn an_article_that_failed_is_analysed_when_it_is_sent_again() -> TestResult {
    let world = World::create().await?;
    let wrong = json!({"summary": 1});
    let provider = answers(&[wrong.clone(), wrong]);
    assert!(world.article(&provider, Some(operation(1))).await.is_err());
    assert_eq!(provider.call_count()?, 2);

    let idle = answers(&[article_answer("Unused.")]);
    for sent in [Some(operation(1)), None] {
        assert!(world.article(&idle, sent).await.is_err());
    }
    assert_eq!(idle.call_count()?, 0);

    let good = answers(&[article_answer("Good.")]);
    assert_eq!(
        world.article(&good, Some(operation(2))).await?,
        DocumentIntakeOutcome::Analysed
    );
    assert_eq!(world.end(operation(2)).await?.0, "succeeded");
    for sent in [Some(operation(2)), Some(operation(3)), None] {
        assert_eq!(
            world.article(&idle, sent).await?,
            DocumentIntakeOutcome::AlreadyAnalysed
        );
    }
    assert_eq!((good.call_count()?, idle.call_count()?), (1, 0));
    world.cleanup().await
}

#[tokio::test]
async fn a_post_that_failed_is_analysed_when_it_is_sent_again() -> TestResult {
    let world = World::create().await?;
    let wrong = json!({"summary": 1});
    let failing = answers(&[wrong.clone(), wrong]);
    assert!(world.post(&failing, Some(operation(1))).await.is_err());

    let idle = answers(&[post_answer("Unused.")]);
    for sent in [Some(operation(1)), None] {
        assert!(world.post(&idle, sent).await.is_err());
    }
    assert_eq!(idle.call_count()?, 0);

    let good = answers(&[post_answer("Good.")]);
    assert!(world.post(&good, Some(operation(2))).await?);
    assert_eq!(world.end(operation(2)).await?.0, "succeeded");
    assert!(world.post(&idle, None).await?);
    assert_eq!((good.call_count()?, idle.call_count()?), (1, 0));
    world.cleanup().await
}
