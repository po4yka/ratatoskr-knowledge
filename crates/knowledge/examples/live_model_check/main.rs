//! Live check of the configured models, run by hand and outside every gate: it spends real credit.
//!
//! It sends the committed evaluation cases, three Russian articles and one Russian case for each other
//! family through the real provider, with the prompt and the validation of the family. It also asks
//! the embeddings provider whether a query finds its own text, also across the languages. It needs no database, so its calls are not in the spend
//! ledger: at most 11 answers of `RATATOSKR__LIMITS__PROVIDER_MAX_OUTPUT_TOKENS` and 15 short texts.
//!
//! ```text
//! set -a; . /path/to/knowledge.conf; set +a
//! cargo run --locked -p ratatoskr-knowledge --example live_model_check
//! ```
//!
//! The configuration is that of the service; the keys that matter are those of
//! `RATATOSKR__PROVIDER__`, and without the embeddings key that part is left out. The output holds
//! numbers, closed names and fixture ids, never a prompt, a source text or an answer. The exit code is
//! 1 when a case or a query failed.

mod check;

fn main() -> Result<std::process::ExitCode, Box<dyn std::error::Error>> {
    let config = ratatoskr_knowledge::Config::load()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let passed = runtime.block_on(check::run(&config, &mut std::io::stdout()))?;
    Ok(std::process::ExitCode::from(u8::from(!passed)))
}
