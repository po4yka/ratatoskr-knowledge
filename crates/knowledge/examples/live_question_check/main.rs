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
//! cargo run --locked -p ratatoskr-knowledge --example live_question_check -- cross_language 5
//! ```
//!
//! The keys that matter are those of `RATATOSKR__PROVIDER__`. Without the embeddings key the words
//! alone rank, and the questions in another language than their source fail. The second
//! form asks only the questions of one kind, each so many times, under the same bound. The output has
//! the invented questions with their answers and never the key. The exit code is 1 when a question
//! failed.

mod check;

fn main() -> Result<std::process::ExitCode, Box<dyn std::error::Error>> {
    let config = ratatoskr_knowledge::Config::load()?;
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let repeated = check::repeated(&arguments)?;
    let runtime = tokio::runtime::Runtime::new()?;
    let passed = runtime.block_on(check::run(&config, repeated, &mut std::io::stdout()))?;
    Ok(std::process::ExitCode::from(u8::from(!passed)))
}
