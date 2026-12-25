//! The choice and the prices of the paid providers.

use ratatoskr_knowledge::Config;

/// Without a price every cost ceiling would be compared with zero and never refuse a call.
#[test]
fn a_provider_with_a_key_needs_its_prices() -> Result<(), Box<dyn std::error::Error>> {
    let openrouter = [
        ("RATATOSKR__PROVIDER__OPENROUTER__API_KEY", "sk-or-LEAKME"),
        (
            "RATATOSKR__PROVIDER__OPENROUTER__MODEL",
            "openai/gpt-oss-20b",
        ),
        (
            "RATATOSKR__PROVIDER__OPENROUTER__INPUT_MICRO_USD_PER_MTOKEN",
            "0",
        ),
        (
            "RATATOSKR__PROVIDER__OPENROUTER__OUTPUT_MICRO_USD_PER_MTOKEN",
            "0",
        ),
    ];
    let embeddings = [
        ("RATATOSKR__PROVIDER__EMBEDDINGS__PROVIDER", "openai"),
        ("RATATOSKR__PROVIDER__EMBEDDINGS__API_KEY", "sk-LEAKME"),
        (
            "RATATOSKR__PROVIDER__EMBEDDINGS__MODEL",
            "text-embedding-3-small",
        ),
        (
            "RATATOSKR__PROVIDER__EMBEDDINGS__INPUT_MICRO_USD_PER_MTOKEN",
            "0",
        ),
    ];
    for entries in [openrouter, embeddings] {
        Config::from_environment(entries)?;
        for (missing, _) in entries
            .iter()
            .filter(|(key, _)| key.ends_with("_PER_MTOKEN"))
        {
            let rest = entries.into_iter().filter(|(key, _)| key != missing);
            let diagnostic = Config::from_environment(rest)
                .expect_err("a missing price must stop the start")
                .to_string();
            assert!(diagnostic.contains(missing), "{diagnostic}");
            assert!(!diagnostic.contains("LEAKME"));
        }
    }
    Ok(())
}

/// Exactly one provider is active, and each has the API root that its documentation names.
#[test]
fn the_embeddings_provider_is_chosen_by_name() -> Result<(), Box<dyn std::error::Error>> {
    let with = |provider: Option<&str>, model: &str| {
        let mut entries = vec![
            (
                "RATATOSKR__PROVIDER__EMBEDDINGS__API_KEY",
                "sk-embed-LEAKME".to_owned(),
            ),
            ("RATATOSKR__PROVIDER__EMBEDDINGS__MODEL", model.to_owned()),
            (
                "RATATOSKR__PROVIDER__EMBEDDINGS__INPUT_MICRO_USD_PER_MTOKEN",
                "20000".to_owned(),
            ),
        ];
        entries.extend(
            provider.map(|name| ("RATATOSKR__PROVIDER__EMBEDDINGS__PROVIDER", name.to_owned())),
        );
        Config::from_environment(entries)
    };
    for (name, model, base_url) in [
        (
            "openai",
            "text-embedding-3-small",
            "https://api.openai.com/v1",
        ),
        (
            "openrouter",
            "openai/text-embedding-3-small",
            "https://openrouter.ai/api/v1",
        ),
        (
            "gemini",
            "gemini-embedding-2",
            "https://generativelanguage.googleapis.com/v1beta",
        ),
    ] {
        let embeddings = with(Some(name), model)?
            .provider
            .embeddings
            .ok_or("embeddings provider must be configured")?;
        assert_eq!(embeddings.backend.as_str(), name);
        assert_eq!(embeddings.base_url, base_url);
    }

    for (provider, model, key) in [
        (None, "text-embedding-3-small", "EMBEDDINGS__PROVIDER"),
        (Some("cohere"), "embed-v4", "EMBEDDINGS__PROVIDER"),
        (
            Some("gemini"),
            "models/gemini-embedding-2",
            "EMBEDDINGS__MODEL",
        ),
    ] {
        let diagnostic = with(provider, model)
            .expect_err("the combination must be refused")
            .to_string();
        assert!(diagnostic.contains(key), "{diagnostic}");
        assert!(!diagnostic.contains("LEAKME"));
    }
    Ok(())
}

/// Without the setting the model decides, as before. A wrong value must not become that silently.
#[test]
fn the_reasoning_effort_is_a_closed_list() -> Result<(), Box<dyn std::error::Error>> {
    const KEY: &str = "RATATOSKR__PROVIDER__OPENROUTER__REASONING_EFFORT";
    let with = |effort: Option<&str>| {
        let mut entries = vec![
            ("RATATOSKR__PROVIDER__OPENROUTER__API_KEY", "sk-or-LEAKME"),
            ("RATATOSKR__PROVIDER__OPENROUTER__MODEL", "a/model"),
            (
                "RATATOSKR__PROVIDER__OPENROUTER__INPUT_MICRO_USD_PER_MTOKEN",
                "0",
            ),
            (
                "RATATOSKR__PROVIDER__OPENROUTER__OUTPUT_MICRO_USD_PER_MTOKEN",
                "0",
            ),
        ];
        entries.extend(effort.map(|value| (KEY, value)));
        Config::from_environment(entries)
    };
    let configured = |effort: Option<&str>| -> Result<_, Box<dyn std::error::Error>> {
        Ok(
            serde_json::to_value(with(effort)?)?["provider"]["openrouter"]["reasoning_effort"]
                .take(),
        )
    };
    assert_eq!(configured(None)?, serde_json::Value::Null);
    for effort in ["none", "minimal", "low", "medium", "high", "xhigh", "max"] {
        assert_eq!(configured(Some(effort))?, effort);
    }
    for wrong in ["", "Low", "LEAKME"] {
        let diagnostic = with(Some(wrong))
            .expect_err("an unknown effort must stop the start")
            .to_string();
        assert!(diagnostic.contains(KEY), "{diagnostic}");
        assert!(diagnostic.contains("must be none, minimal"), "{diagnostic}");
        assert!(!diagnostic.contains("LEAKME"));
    }
    Ok(())
}
