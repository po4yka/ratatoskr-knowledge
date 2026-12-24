//! The one connection to the bus that the ingest and the recap workers share.

use std::path::Path;
use std::time::Duration;

use ratatoskr_service_runtime::Backoff;
use tokio_util::sync::CancellationToken;

/// The inbox prefix of every connection this service opens (XR-021 CONTRACTS.md R3-01).
///
/// The Knowledge identity may subscribe to this prefix and nothing else, so another service's
/// deliveries are never readable from here; `deploy/nats/identity.conf` carries the same literal.
const INBOX_PREFIX: &str = "_INBOX_knowledge";

/// The wait between two attempts to open the first connection.
const CONNECT_RETRY: Backoff = Backoff::new(Duration::from_secs(1), Duration::from_secs(30));

/// Why the connection could not be opened. Carries no endpoint and no credential.
#[derive(Debug, thiserror::Error)]
enum ConnectFailure {
    #[error("the bus credentials file cannot be read: {0}")]
    Credentials(std::io::ErrorKind),
    #[error("the bus refused the connection: {0}")]
    Connect(async_nats::ConnectErrorKind),
}

/// Connects, and tries again until it succeeds. Returns `None` when `shutdown` comes first.
///
/// The workers start after this returns, and not on a client that is still connecting: until the
/// first connection such a client reports a payload limit of zero, and the relay would give up
/// every waiting fact as too large. Later losses of the connection are repaired by the client.
pub(crate) async fn connect_until(
    endpoint: &str,
    credentials: Option<&Path>,
    shutdown: &CancellationToken,
) -> Option<async_nats::Client> {
    let mut failures = 0_u32;
    loop {
        let failure = match shutdown
            .run_until_cancelled(connect(endpoint, credentials))
            .await?
        {
            Ok(client) => return Some(client),
            Err(failure) => failure,
        };
        failures = failures.saturating_add(1);
        tracing::warn!(class = "bus_unavailable", error = %failure, "the bus workers wait for the bus");
        shutdown
            .run_until_cancelled(tokio::time::sleep(CONNECT_RETRY.delay(failures)))
            .await?;
    }
}

/// Connects with the `NKey` seed read from `credentials`, or anonymously when it is absent.
async fn connect(
    endpoint: &str,
    credentials: Option<&Path>,
) -> Result<async_nats::Client, ConnectFailure> {
    let options = match credentials {
        Some(path) => {
            let seed = tokio::fs::read_to_string(path)
                .await
                .map_err(|error| ConnectFailure::Credentials(error.kind()))?;
            async_nats::ConnectOptions::with_nkey(seed.trim().to_owned())
        }
        None => async_nats::ConnectOptions::new(),
    };
    options
        .custom_inbox_prefix(INBOX_PREFIX)
        .connect(endpoint)
        .await
        .map_err(|error| ConnectFailure::Connect(error.kind()))
}
