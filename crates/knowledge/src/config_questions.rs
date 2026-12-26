//! Configuration of the library questions (`RATATOSKR__QUESTIONS__*`).

use serde::Serialize;

use crate::Config;
use crate::config::ConfigError;

const ENABLED: &str = "RATATOSKR__QUESTIONS__ENABLED";
const RETENTION_DAYS: &str = "RATATOSKR__QUESTIONS__RETENTION_DAYS";

/// The most days that a question can be kept.
const MAX_RETENTION_DAYS: u16 = 3_650;

/// The questions of the users about their own library. They spend the limit of the new work.
#[derive(Debug, Clone, Serialize)]
pub struct QuestionsConfig {
    /// Whether this process takes and answers questions.
    pub enabled: bool,
    /// The days after which a question and its answer are deleted.
    pub retention_days: u16,
}

impl Default for QuestionsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            retention_days: 1,
        }
    }
}

/// Applies one `RATATOSKR__QUESTIONS__*` entry.
pub(crate) fn apply_questions_entry(
    questions: &mut QuestionsConfig,
    key: &str,
    value: &str,
) -> Result<(), ConfigError> {
    match key {
        ENABLED => {
            questions.enabled = value
                .parse::<bool>()
                .map_err(|_| ConfigError::new(key, "must be true or false"))?;
        }
        RETENTION_DAYS => {
            questions.retention_days = value
                .parse::<u16>()
                .ok()
                .filter(|days| (1..=MAX_RETENTION_DAYS).contains(days))
                .ok_or_else(|| ConfigError::new(key, "must be from 1 to 3650"))?;
        }
        _ => return Err(ConfigError::new(key, "is not recognized")),
    }
    Ok(())
}

/// A question needs a paid model. A fixture cannot answer one.
pub(crate) fn validate_questions(config: &Config) -> Result<(), ConfigError> {
    if config.questions.enabled && config.provider.openrouter.is_none() {
        return Err(ConfigError::new(
            "RATATOSKR__PROVIDER__OPENROUTER__API_KEY",
            "is required when questions are enabled",
        ));
    }
    Ok(())
}
