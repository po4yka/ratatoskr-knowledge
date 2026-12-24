//! The one connection to the bus that the ingest and the recap workers share.

use std::path::Path;

/// The inbox prefix of every connection this service opens (XR-021 CONTRACTS.md R3-01).
///
/// The Knowledge identity may subscribe to this prefix and nothing else, so another service's
/// deliveries are never readable from here; `deploy/nats/identity.conf` carries the same literal.
const INBOX_PREFIX: &str = "_INBOX_knowledge";

/// Why the connection could not be opened. Carries no endpoint and no credential.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ConnectFailure {
    #[error("the bus credentials file cannot be read: {0}")]
    Credentials(std::io::ErrorKind),
    #[error("the bus refused the connection: {0}")]
    Connect(async_nats::ConnectErrorKind),
}

/// Connects with the `NKey` seed read from `credentials`, or anonymously when it is absent.
pub(crate) async fn connect(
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
