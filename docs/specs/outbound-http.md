# Outbound HTTP

Which certificates every outbound HTTP client of Knowledge trusts.

- Every client verifies a server certificate against the `webpki-roots` trust anchors that are compiled into
  the binary, through the `aws-lc-rs` crypto provider.
- Building a client never reads the certificate store of the host. A client is built without an error when
  `SSL_CERT_FILE` and `SSL_CERT_DIR` point at an empty directory.
