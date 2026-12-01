## Context

`reqwest` 0.13 is built with `rustls-no-provider` so that `aws-lc-rs` stays out of the build. In that mode, a client that `reqwest` configures itself uses `rustls-platform-verifier`, which reads the host store when the client is built. `po4yka/ratatoskr-github` (`crates/catalog/src/provider/transport.rs`) and `po4yka/ratatoskr-instagram` (`crates/instagram-archive/src/http_client.rs`) give `reqwest` a preconfigured rustls configuration instead.

## Decisions

- **Per-client configuration.** `client_builder` builds a `rustls::ClientConfig` with `builder_with_provider(ring)`, `with_safe_default_protocol_versions`, the `webpki-roots` anchors and no client authentication, and passes it through `tls_backend_preconfigured`. No process-wide `install_default` is necessary, because nothing in this repository lets `reqwest` build its own TLS configuration.
- **ALPN.** `reqwest` sets the ALPN offer only on a configuration that it builds itself. The workspace enables no HTTP/2 feature of `reqwest`, so the configuration offers `http/1.1` only.
- **Failure path.** `reqwest` has no public constructor for its error type. If the rustls configuration cannot be built, `client_builder` passes an unrecognized preconfigured backend, so `build` fails and each caller maps the failure to its own error, as before.
- **Test.** The test runs one test of the same test binary in a child process with `SSL_CERT_FILE` and `SSL_CERT_DIR` set to an empty directory. A child process keeps the environment change out of the other tests and needs no `unsafe` `set_var`. On macOS the platform verifier does not read these variables, so the test fails before the fix only on Linux, which is the CI and deployment platform. A second test pins the `http/1.1` ALPN offer and the `ring` cipher suites of the configuration.

## Risks

- The compiled-in roots change only when `webpki-roots` is updated. Dependabot and the fleet dependency refresh update it.
