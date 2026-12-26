//! Runs the committed offline evaluation corpus and prints its stable reports.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let report = ratatoskr_knowledge::run_committed_evaluation()?;
    let injections = ratatoskr_knowledge::score_question_injections()?;
    let reports = [
        ratatoskr_knowledge::render_report(&report),
        ratatoskr_knowledge::render_question_injections(&injections),
    ];
    let stdout = std::io::stdout();
    let mut output = stdout.lock();
    match std::io::Write::write_all(&mut output, reports.concat().as_bytes()) {
        Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        outcome => Ok(outcome?),
    }
}
