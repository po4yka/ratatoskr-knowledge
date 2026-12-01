## Why

With `reqwest` 0.13, the dependency refresh DEP-032 moved the four outbound HTTP clients (OpenRouter, embeddings, GitHub README, channel-digest source) from the Mozilla roots compiled into the binary to the host certificate store through `rustls-platform-verifier`. Building a client now fails when the host store is empty. This failure also stops the two clients that call loopback services over plain HTTP, so ingest and the channel recap cannot start on such a host. The repository owner decided to go back to compiled-in roots (task DEP-032R).

## What Changes

- `http_client::client_builder` gives `reqwest` a complete rustls configuration for each client: the `ring` provider and the `webpki-roots` trust anchors. The trust decision no longer reads host files, and the function installs no process-wide crypto provider.
- Every other client setting stays: connect timeout, request deadlines, `redirect::Policy::none()`, response body caps.
- `deploy/README.md` and the `Dockerfile` comment describe compiled-in roots instead of the host store. They also say that a `tls://` NATS endpoint still reads the host store, because `async-nats` loads it.
- `webpki-roots` becomes a direct dependency. `rustls-platform-verifier` stays in `Cargo.lock` because the `reqwest` feature `rustls-no-provider` requires it; no client uses it.

## Capabilities

### New Capabilities

- `outbound-http`: the trust anchors of the outbound HTTP clients.

## Impact

`crates/knowledge/src/http_client.rs`, `crates/knowledge/Cargo.toml`, `Cargo.toml`, `Cargo.lock`, `deploy/README.md`, `Dockerfile`. No contract, event, schema or persisted output changes, so no other repository is affected and no reanalysis is necessary.
