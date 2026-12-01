//! The one place that starts an outbound HTTP client builder.

/// Returns a `reqwest` client builder whose TLS uses the `ring` crypto provider.
///
/// `reqwest` is built with `rustls-no-provider`, so a rustls crypto provider must be installed in
/// the process before a client is built; without one, `build` panics. The workspace uses `ring`
/// for every TLS stack (sqlx, async-nats), so this installs `ring` as the process default. An
/// `Err` from `install_default` means that a provider is installed already, which is the state
/// this function needs.
///
/// Server certificates are checked against the host trust store (`rustls-platform-verifier`), not
/// against roots compiled into the binary. On Linux the store is `/etc/ssl/certs` from the
/// `ca-certificates` package; when it holds no certificate, `build` fails, so a service whose
/// configuration enables an HTTP client does not start.
pub(crate) fn client_builder() -> reqwest::ClientBuilder {
    let _already_installed = rustls::crypto::ring::default_provider().install_default();
    reqwest::Client::builder()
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
