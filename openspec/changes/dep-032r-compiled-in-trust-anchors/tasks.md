## 0. OpenSpec change

- [x] 0.1 Write this change and run `openspec validate --all --strict`. Documentation cannot start from a failing test.

## 1. Compiled-in trust anchors

- [x] 1.1 RED: add `crates/knowledge/src/http_client.rs::tests::clients_build_when_the_host_certificate_store_is_empty`, which runs `child_builds_a_client` in a child process with `SSL_CERT_FILE` and `SSL_CERT_DIR` set to an empty directory; on Linux, confirm that the child fails because `build` returns an error.
- [x] 1.2 GREEN: give `client_builder` a preconfigured rustls configuration with the `ring` provider and the `webpki-roots` anchors, and add `webpki-roots` as a direct dependency.
- [x] 1.3 Add `crates/knowledge/src/http_client.rs::tests::the_tls_configuration_offers_http1_through_the_ring_provider`, which pins the `http/1.1` ALPN offer and the `ring` cipher suites. It pins behaviour that 1.2 added, so it cannot start from a failing test.

## 2. Documents and dependencies

- [x] 2.1 Make `deploy/README.md` and the `Dockerfile` comment describe compiled-in roots, and say that a `tls://` NATS endpoint still reads the host store. Documentation cannot start from a failing test.
- [x] 2.2 Keep `rustls-platform-verifier` only because `reqwest` requires it, and run `cargo deny --locked check`. A dependency check cannot start from a failing test.
- [x] 2.3 Run the gate command list in `DEVELOPMENT.md`.
