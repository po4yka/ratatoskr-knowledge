## ADDED Requirements

### Requirement: Outbound HTTP clients trust compiled-in roots only

Every outbound HTTP client SHALL verify server certificates against the `webpki-roots` trust anchors compiled into the binary, through the `ring` crypto provider. Building a client SHALL NOT read the host certificate store.

#### Scenario: The host certificate store is empty

- **WHEN** a client is built in a process whose `SSL_CERT_FILE` and `SSL_CERT_DIR` point at an empty directory
- **THEN** the client is built without an error
