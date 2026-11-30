//! The one place that starts an outbound HTTP client builder.

/// Returns a `reqwest` client builder whose TLS uses the `ring` crypto provider.
///
/// `reqwest` is built with `rustls-no-provider`, so a rustls crypto provider must be installed in
/// the process before a client is built; without one, `build` panics. The workspace uses `ring`
/// for every TLS stack (sqlx, async-nats), so this installs `ring` as the process default. An
/// `Err` from `install_default` means that a provider is installed already, which is the state
/// this function needs.
pub(crate) fn client_builder() -> reqwest::ClientBuilder {
    let _already_installed = rustls::crypto::ring::default_provider().install_default();
    reqwest::Client::builder()
}
