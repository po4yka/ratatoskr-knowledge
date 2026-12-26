# Knowledge threat model

## Assets

Private documents/conversations, model credentials, prompts, derived insights, embeddings, search authorization, budgets, and audit records.

## Threats and controls

- **Prompt injection:** separate trusted instructions from quoted source data; no implicit tools; explicit allowlists.
- **Cross-user retrieval leak:** owner filters at storage/query boundaries before ranking, plus adversarial tests.
- **Sensitive provider disclosure:** accepted by the owner. Any source, private conversations included, may go to
  the configured model and embedding providers. Calls use TLS, and each analysis call leaves a stored attempt.
- **Hallucinated/unsupported claims:** structured contracts, citations, grounding evaluation, and UI provenance.
- **Index poisoning:** source authority/version validation and immutable provenance.
- **Cost/availability abuse:** quotas, bounded context, retries, concurrency, cancellation, and circuit breakers.
- **Raw response/log leak:** protected BlobStore, strict access, safe errors, no content labels.
- **Embedding inversion risk:** treat vectors as sensitive and delete/authorize like source text.
- **Mutable or foreign channel evidence:** retrieve only through the authenticated loopback digest
  source and verify owner/run/window/count/canonical and per-revision digests before inference.
- **Channel prompt injection:** keep fixed policy, schema, labels, and untrusted complete revisions in
  separate fields; forbid external fetch and reject foreign/omitted citations and generated URLs.
- **Question prompt injection:** each passage is one JSON line under its own number; an answer that cites an unknown
  passage, has a link or repeats an uncited passage is not shown ([rules](specs/library-questions.md)).
- **Consumer authority drift:** open only the exact pre-provisioned durable and remain unready on any
  subject, ack-policy, deadline, source, or credential mismatch.
- **Recap result exfiltration:** keep the result read on loopback behind a separate redacted service
  secret, authenticate before parsing identifiers, return only the closed typed recap and exact
  digest, cap/no-store every response, and make missing, incomplete, and foreign identities
  indistinguishable.
- **Stored recap corruption:** recompute SHA-256 and re-run the closed schema on every read; return a
  content-free `502` rather than truncating, repairing, or exposing partial bytes.

Re-review for tools/agents, new providers, external search, shared collections, local models, or cross-user collaboration.
