//! The one place that starts an outbound HTTP client builder.

use std::sync::Arc;

use crate::{ProviderError, ProviderFailure, ProviderFailureClass};

/// Returns a `reqwest` client builder whose TLS trusts only the roots compiled into the binary.
///
/// `reqwest` is built with `rustls-no-provider`. A client that `reqwest` configures itself in that
/// mode checks certificates against the host store (`rustls-platform-verifier`), and `build`
/// fails when that store holds no certificate. This builder gets a complete rustls configuration
/// instead: the `aws-lc-rs` provider, which every TLS stack of the workspace uses (sqlx, async-nats),
/// and the Mozilla trust anchors from `webpki-roots`. Building a client reads no host file, and
/// no process-wide crypto provider is installed.
///
/// TLS options set on the returned builder (`min_tls_version`, extra roots, `danger_*`) have no
/// effect: `reqwest` applies them only to a configuration that it builds itself.
pub(crate) fn client_builder() -> reqwest::ClientBuilder {
    let builder = reqwest::Client::builder();
    // `reqwest` has no public constructor for its error type. A TLS configuration that cannot be
    // built becomes an unrecognized preconfigured backend, so `build` fails and each caller maps
    // the failure to its own error.
    match tls_config() {
        Ok(tls) => builder.tls_backend_preconfigured(tls),
        Err(_) => builder.tls_backend_preconfigured(()),
    }
}

/// The rustls configuration of every outbound client: the `aws-lc-rs` provider and the `webpki-roots`
/// trust anchors. `reqwest` sets the ALPN offer only on a configuration that it builds itself, and
/// the workspace enables HTTP/1 only, so this configuration offers only `http/1.1`.
fn tls_config() -> Result<rustls::ClientConfig, rustls::Error> {
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_root_certificates(roots)
    .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

/// Classifies a provider request that got no HTTP answer.
///
/// A connection that was never established is a network fault, also when it ran into the connect
/// timeout: the provider got no request and bills nothing. After that a timeout stays a timeout.
pub(crate) fn send_failure(error: &reqwest::Error) -> ProviderFailure {
    if error.is_timeout() && !error.is_connect() {
        return timeout_failure();
    }
    ProviderFailure {
        error: ProviderError::Transient,
        class: ProviderFailureClass::Network,
        http_status: None,
        ceiling: None,
        usage: None,
    }
}

/// Reads a provider answer in parts and never holds more of it than `byte_cap`.
///
/// A connection that breaks here keeps the status of the answer, because the provider has done the
/// work: [`ProviderFailure::may_be_billed`] and the retry of the adapters depend on it.
pub(crate) async fn read_capped(
    mut response: reqwest::Response,
    byte_cap: usize,
) -> Result<Vec<u8>, ProviderFailure> {
    let mut bytes = Vec::new();
    loop {
        let chunk = match response.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => return Ok(bytes),
            Err(error) if error.is_timeout() => return Err(timeout_failure()),
            Err(_) => {
                return Err(ProviderFailure {
                    error: ProviderError::Transient,
                    class: ProviderFailureClass::Network,
                    http_status: Some(response.status().as_u16()),
                    ceiling: None,
                    usage: None,
                });
            }
        };
        if bytes.len().saturating_add(chunk.len()) > byte_cap {
            return Err(ProviderFailure {
                error: ProviderError::Permanent,
                class: ProviderFailureClass::SizeLimit,
                http_status: None,
                ceiling: None,
                usage: None,
            });
        }
        bytes.extend_from_slice(&chunk);
    }
}

const fn timeout_failure() -> ProviderFailure {
    ProviderFailure {
        error: ProviderError::Transient,
        class: ProviderFailureClass::Timeout,
        http_status: None,
        ceiling: None,
        usage: None,
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    /// Set only in the child process that [`clients_build_when_the_host_certificate_store_is_empty`]
    /// starts.
    const CHILD_MARKER: &str = "RATATOSKR_KNOWLEDGE_TEST_EMPTY_HOST_STORE";

    /// Builds a client. It does work only in the child process, whose host certificate store is
    /// empty; in an ordinary test run it returns at once.
    #[test]
    fn child_builds_a_client() {
        if std::env::var_os(CHILD_MARKER).is_none() {
            return;
        }
        let built = super::client_builder().build();
        assert!(built.is_ok(), "the client was not built: {built:?}");
    }

    #[test]
    fn the_tls_configuration_offers_http1_through_the_aws_lc_rs_provider() {
        let config = super::tls_config().unwrap();
        assert_eq!(config.alpn_protocols, vec![b"http/1.1".to_vec()]);
        let suites = |provider: &rustls::crypto::CryptoProvider| {
            provider
                .cipher_suites
                .iter()
                .map(rustls::SupportedCipherSuite::suite)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            suites(config.crypto_provider()),
            suites(&rustls::crypto::aws_lc_rs::default_provider())
        );
    }

    #[test]
    fn clients_build_when_the_host_certificate_store_is_empty() {
        let empty = std::env::temp_dir().join(format!(
            "ratatoskr-knowledge-empty-host-store-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&empty).unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "http_client::tests::child_builds_a_client"])
            .args(["--nocapture", "--test-threads", "1"])
            .env(CHILD_MARKER, "1")
            .env("SSL_CERT_FILE", &empty)
            .env("SSL_CERT_DIR", &empty)
            .output()
            .unwrap();
        std::fs::remove_dir(&empty).unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stdout.contains("running 1 test"),
            "the child did not run its test: {stdout}{stderr}"
        );
        assert!(
            output.status.success(),
            "the client was not built with an empty host certificate store: {stdout}{stderr}"
        );
    }
}
