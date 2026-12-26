//! Live check of the library questions, run by hand and outside every gate: it spends real credit.
//!
//! It fills a disposable database with the invented library of `fixtures/questions/`, embeds it with
//! the configured model, and sends every question through the worker of the service: search, prompt,
//! model, checks and repair. The spend ledger of that database refuses a call that could bring the
//! check above 0.18 US dollars.
//!
//! ```text
//! set -a; . /path/to/knowledge.conf; set +a
//! export KNOWLEDGE_TEST_DATABASE_URL=postgres://knowledge:knowledge@127.0.0.1:15434/knowledge
//! cargo run --locked -p ratatoskr-knowledge --example live_question_check
//! ```
//!
//! The keys that matter are those of `RATATOSKR__PROVIDER__`. Without the embeddings key the words
//! alone rank, and the questions in another language than their source fail. The output holds
//! numbers, closed names and fixture ids, never a question, a passage or an answer. The exit code is
//! 1 when a question failed.

mod check;

fn main() -> Result<std::process::ExitCode, Box<dyn std::error::Error>> {
    let config = ratatoskr_knowledge::Config::load()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let passed = runtime.block_on(check::run(&config, &mut std::io::stdout()))?;
    Ok(std::process::ExitCode::from(u8::from(!passed)))
}
