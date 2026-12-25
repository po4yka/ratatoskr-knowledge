//! Which spend limit pays for a delivery is decided from the fact alone.

use ratatoskr_event_envelope::{EventEnvelope, EventPayload as _};
use ratatoskr_knowledge::AnalysisWork;
use ratatoskr_social_contracts::SocialSourceCaptured;
use serde_json::{Value, json};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
const OPERATION: &str = "018f0000-0000-7000-8000-000000000b01";

fn envelope(event_type: &str, payload: &Value) -> Result<EventEnvelope, serde_json::Error> {
    serde_json::from_value(json!({
        "event_id": "018f0000-0000-7000-8000-000000000a01",
        "event_type": event_type,
        "occurred_at": "2026-08-27T06:00:00Z",
        "producer": "ratatoskr-x",
        "aggregate_id": "social_source:018f0000-0000-7000-8000-000000000a02",
        "correlation_id": "operation:018f0000-0000-7000-8000-000000000b01",
        "tenant_id": OWNER,
        "schema_version": 1,
        "payload": payload,
    }))
}

fn post(event_type: &str, acquisition: &str, operation: bool) -> TestResult<EventEnvelope> {
    let mut payload = json!({"source": {
        "social_source_id": "018f0000-0000-7000-8000-000000000a02",
        "owner": OWNER,
        "platform": "x",
        "external_post_id": "42",
        "captured_at": "2026-08-27T06:00:00Z",
        "text": "A useful post.",
        "content_digest": {"algorithm": "sha256", "hex": "a".repeat(64)},
        "acquisition": acquisition,
        "saved_authority": "explicit_user_capture",
        "completeness": "complete",
        "upstream_availability": "available",
    }});
    if operation && let Some(object) = payload.as_object_mut() {
        object.insert("operation_id".to_owned(), OPERATION.into());
    }
    let envelope = envelope(event_type, &payload)?;
    // The two facts have the same members, and a payload that cannot be read would count as new.
    if event_type == SocialSourceCaptured::EVENT_TYPE {
        envelope.payload_as::<SocialSourceCaptured>()?;
    }
    Ok(envelope)
}

#[test]
fn a_post_is_archive_work_only_when_an_import_or_a_sync_brought_it() -> TestResult {
    for event_type in ["social.source.captured.v1", "social.source.updated.v1"] {
        for (acquisition, expected) in [
            ("data_export", AnalysisWork::Archive),
            ("official_api", AnalysisWork::Archive),
            ("legacy_import", AnalysisWork::Archive),
            ("sent_link", AnalysisWork::New),
            ("browser_extension", AnalysisWork::New),
            ("share_extension", AnalysisWork::New),
            ("public_resolution", AnalysisWork::New),
        ] {
            assert_eq!(
                AnalysisWork::of(&post(event_type, acquisition, false)?),
                expected,
                "{event_type} by {acquisition}"
            );
            assert_eq!(
                AnalysisWork::of(&post(event_type, acquisition, true)?),
                AnalysisWork::New,
                "a user waits for {acquisition}"
            );
        }
    }
    Ok(())
}

#[test]
fn an_ai_archive_is_archive_work_and_every_other_family_is_new() -> Result<(), serde_json::Error> {
    for (event_type, expected) in [
        ("ai_archive.conversation.added.v1", AnalysisWork::Archive),
        ("ai_archive.conversation.updated.v1", AnalysisWork::Archive),
        ("ai_archive.project.added.v1", AnalysisWork::Archive),
        ("content.document.extracted.v1", AnalysisWork::New),
        ("notes.file.changed.v1", AnalysisWork::New),
        // The request does not say where it comes from, and a user can have asked for it.
        (
            "knowledge.repository_analysis.requested.v1",
            AnalysisWork::New,
        ),
    ] {
        assert_eq!(
            AnalysisWork::of(&envelope(event_type, &json!({}))?),
            expected,
            "{event_type}"
        );
    }
    Ok(())
}
