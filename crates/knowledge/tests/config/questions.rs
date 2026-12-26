//! The settings of the library questions.

use ratatoskr_knowledge::Config;

use super::{INPUT_PRICE, OUTPUT_PRICE};

#[test]
fn questions_are_off_kept_until_deleted_and_need_a_paid_model()
-> Result<(), Box<dyn std::error::Error>> {
    let config = Config::default();
    assert!(!config.questions.enabled);
    assert_eq!(config.questions.retention_days, None);

    let enabled = ("RATATOSKR__QUESTIONS__ENABLED", "true");
    let refused = Config::from_environment([enabled]).expect_err("a model is required");
    assert!(
        refused
            .to_string()
            .contains("RATATOSKR__PROVIDER__OPENROUTER__API_KEY")
    );
    let config = Config::from_environment([
        enabled,
        ("RATATOSKR__QUESTIONS__RETENTION_DAYS", "3650"),
        ("RATATOSKR__PROVIDER__OPENROUTER__API_KEY", "test-only"),
        ("RATATOSKR__PROVIDER__OPENROUTER__MODEL", "vendor/model"),
        INPUT_PRICE,
        OUTPUT_PRICE,
    ])?;
    assert!(config.questions.enabled);
    assert_eq!(config.questions.retention_days, Some(3_650));
    for wrong in ["0", "3651", "forever"] {
        let refused = Config::from_environment([("RATATOSKR__QUESTIONS__RETENTION_DAYS", wrong)]);
        assert!(refused.is_err(), "{wrong}");
    }
    Ok(())
}
