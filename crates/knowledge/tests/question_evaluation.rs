//! The recorded attacks on the question prompt keep their verdicts.

use ratatoskr_knowledge::{render_question_injections, score_question_injections};

#[test]
fn every_recorded_attack_gets_its_verdict() -> Result<(), Box<dyn std::error::Error>> {
    let scores = score_question_injections()?;
    let report = render_question_injections(&scores);
    for rule in ["link", "uncited", "passage", "schema", "nothing_found"] {
        assert!(scores.iter().any(|score| score.verdict == rule), "{rule}");
    }
    let last = format!("totals passed={} failed=0\n", scores.len());
    assert!(report.ends_with(&last), "{report}");
    assert_eq!(
        report,
        render_question_injections(&score_question_injections()?)
    );
    Ok(())
}
