//! Helpers shared by the ingest integration-test binaries: the broker topology, the worker
//! configuration and a bounded polling loop.

use std::future::Future;
use std::time::{Duration, Instant};

use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, pull};
use async_nats::jetstream::{self, stream};
use ratatoskr_knowledge::{Config, IngestProviderMode, ProviderSecret};
use ratatoskr_knowledge_service::{EVENTS_STREAM, IngestFamily};

pub(crate) type TestResult = Result<(), Box<dyn std::error::Error>>;

const COMMANDS_STREAM: &str = "ratatoskr_commands";
const CANCELS_DURABLE: &str = "ratatoskr_knowledge_operation_cancels";
const CANCEL_SUBJECT: &str = "cmd.platform.operation.cancel_requested.v1";
const RECAP_DURABLE: &str = "ratatoskr_knowledge_channel_recap";
const RECAP_SUBJECT: &str = "cmd.knowledge.channel_digest_recap.requested.v1";

/// The ack wait the platform provisions on every ingest durable.
pub(crate) const PLATFORM_ACK_WAIT: Duration = Duration::from_mins(2);

/// Recreates both streams and their durables as the platform provisions them, with an
/// ack wait of `ack_wait`: [`PLATFORM_ACK_WAIT`], or a shorter one so a delivery abandoned by a
/// killed worker comes back within the test deadline.
pub(crate) async fn provision_with_ack_wait(
    url: &str,
    ack_wait: Duration,
) -> Result<jetstream::Context, Box<dyn std::error::Error>> {
    provision(url, ack_wait, Duration::from_mins(2)).await
}

/// As [`provision_with_ack_wait`], with the events stream's duplicate window set to `window`: a
/// test that wants to see a message published twice under one `Nats-Msg-Id` shortens it, because
/// the broker collapses a repeat inside the window.
pub(crate) async fn provision(
    url: &str,
    ack_wait: Duration,
    window: Duration,
) -> Result<jetstream::Context, Box<dyn std::error::Error>> {
    let context = jetstream::new(async_nats::connect(url).await?);
    let _absent_is_fine = context.delete_stream(EVENTS_STREAM).await;
    let stream = context
        .create_stream(stream::Config {
            name: EVENTS_STREAM.to_owned(),
            subjects: vec!["evt.>".to_owned()],
            max_messages: 10_000,
            max_bytes: 67_108_864,
            duplicate_window: window,
            ..stream::Config::default()
        })
        .await?;
    for family in IngestFamily::ALL {
        stream
            .create_consumer(pull::Config {
                durable_name: Some(family.durable().to_owned()),
                filter_subject: family.filter().to_owned(),
                ack_policy: AckPolicy::Explicit,
                ack_wait,
                deliver_policy: DeliverPolicy::All,
                max_deliver: -1,
                ..pull::Config::default()
            })
            .await?;
    }
    provision_commands(&context, true).await?;
    Ok(context)
}

/// Recreates the commands stream with the durable of the operation cancels, and the recap durable
/// unless `with_recap` is false.
pub(crate) async fn provision_commands(
    context: &jetstream::Context,
    with_recap: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let _absent_is_fine = context.delete_stream(COMMANDS_STREAM).await;
    let stream = context
        .create_stream(stream::Config {
            name: COMMANDS_STREAM.to_owned(),
            subjects: vec!["cmd.>".to_owned()],
            max_messages: 1_000,
            max_bytes: 16_777_216,
            ..stream::Config::default()
        })
        .await?;
    let mut durables = vec![(CANCELS_DURABLE, CANCEL_SUBJECT)];
    if with_recap {
        durables.push((RECAP_DURABLE, RECAP_SUBJECT));
    }
    for (durable, filter) in durables {
        stream
            .create_consumer(pull::Config {
                durable_name: Some(durable.to_owned()),
                filter_subject: filter.to_owned(),
                ack_policy: AckPolicy::Explicit,
                ack_wait: Duration::from_secs(30),
                deliver_policy: DeliverPolicy::All,
                max_deliver: -1,
                ..pull::Config::default()
            })
            .await?;
    }
    Ok(())
}

pub(crate) fn config(url: &str) -> Config {
    let mut config = Config::default();
    config.ingest.enabled = true;
    url.clone_into(&mut config.ingest.bus_endpoint);
    config.ingest.provider_mode = IngestProviderMode::Fixture;
    config.ingest.github_readme_service_secret =
        Some(ProviderSecret::new("readme-secret".to_owned()));
    config.limits.provider_timeout_ms = 5_000;
    config
}

pub(crate) async fn eventually<F, Fut>(what: &str, mut check: F) -> TestResult
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool, Box<dyn std::error::Error>>>,
{
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        if check().await? {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err(format!("timed out waiting for: {what}").into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
