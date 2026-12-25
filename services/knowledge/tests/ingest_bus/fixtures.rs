//! Events, payloads, a routed provider and a path-routed HTTP stub shared by the ingest tests.

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use ratatoskr_channel_digest_contracts::manifest_path;
use ratatoskr_document_contracts::{
    ContentDocumentExtracted, Document, DocumentAddress, DocumentBlock,
};
use ratatoskr_github_contracts::{
    ReadmeAbsenceReason, ReadmeRevision, RepositoryAnalysisAttributes, RepositoryAnalysisContract,
    RepositoryAnalysisRequested, RepositoryAnalysisRevision, RepositoryFullName,
};
use ratatoskr_identifiers::{
    BlobOwner, BlobRef, BlockId, ContentDigest, DigestAlgorithm, DigestHex, DocumentId, Extensions,
    MediaType, RepositoryAnalysisRequestId, RepositoryId, TenantRef,
};
use ratatoskr_knowledge::test_support::recap::{fixture_manifest_bytes, fixture_source};
use ratatoskr_knowledge::{
    GenerationRequest, LlmProvider, ProviderError, ProviderFailure, ProviderIdentity,
    ProviderResponse, ProviderUsage,
};
use sha2::Digest as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

pub(crate) const OWNER: &str = "user:018f0000-0000-7000-8000-000000000005";
pub(crate) const OTHER_OWNER: &str = "user:018f0000-0000-7000-8000-000000000006";
pub(crate) const SOCIAL: &str = r#"{
  "social_source_id":"018f0000-0000-7000-8000-000000000201",
  "platform":"x", "external_post_id":"1234567890123456789",
  "owner":"user:018f0000-0000-7000-8000-000000000005",
  "captured_at":"2026-08-17T10:00:00Z", "text":"A useful post.",
  "content_digest":{"algorithm":"sha256","hex":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
  "acquisition":"official_api", "saved_authority":"authoritative_platform_state",
  "completeness":"complete", "upstream_availability":"available"
}"#;
pub(crate) const SOCIAL_ANALYSIS: &str = r#"{"summary":"Useful post.","topics":["rust"],"evidence_excerpt":"useful post","confidence":"grounded"}"#;
pub(crate) const ARCHIVE_ANALYSIS: &str = r#"{"summary":"The user asked for a one-line explanation.","summary_message_ids":["msg-0001"],"decisions":[{"text":"Keep the explanation to one line.","message_id":"msg-0001"}]}"#;
pub(crate) const ARTICLE_ANALYSIS: &str = r#"{"summary":"Quokkas crossed the island in March.","key_points":[{"text":"Quokkas were observed.","source_block_indexes":[0]}]}"#;
pub(crate) const REPOSITORY_ANALYSIS_PRESENT: &str = r#"{"summary":"A Rust library.","topics":["rust"],"evidence_excerpt":"Rust library","readme_evidence":"present"}"#;
pub(crate) const REPOSITORY_ANALYSIS_ABSENT: &str = r#"{"summary":"A Rust library.","topics":["rust"],"evidence_excerpt":"Rust library","readme_evidence":"absent"}"#;
pub(crate) const README: &[u8] = b"# Quokkas\nA Rust library for quokkas.\n";
pub(crate) const CONTRACT_CONVERSATION: &str = include_str!(
    "../../../../crates/knowledge/tests/fixtures/ai_archive.conversation.added.v1/claude-added.json"
);
pub(crate) const CONTRACT_TOMBSTONE: &str = include_str!(
    "../../../../crates/knowledge/tests/fixtures/ai_archive.subject.tombstoned.v1/conversation-tombstoned.json"
);

pub(crate) const CAPTURED: &str = "social.source.captured.v1";
pub(crate) const REMOVED: &str = "social.source.removed.v1";
pub(crate) const CONVERSATION_ADDED: &str = "ai_archive.conversation.added.v1";
pub(crate) const REPOSITORY_REQUESTED: &str = "knowledge.repository_analysis.requested.v1";
pub(crate) const EVENT_A: &str = "018f0000-0000-7000-8000-000000000b11";
pub(crate) const EVENT_B: &str = "018f0000-0000-7000-8000-000000000b12";
pub(crate) const EVENT_C: &str = "018f0000-0000-7000-8000-000000000b13";
pub(crate) const EVENT_D: &str = "018f0000-0000-7000-8000-000000000b14";

/// Answers each analysis family with its own canned response, whatever the call order.
#[derive(Debug)]
pub(crate) struct RoutedProvider {
    answers: Vec<(&'static str, &'static str)>,
}

impl LlmProvider for RoutedProvider {
    fn identity(&self) -> ProviderIdentity {
        ProviderIdentity {
            provider: "scripted_fake".to_owned(),
            model: "fake_default_v1".to_owned(),
        }
    }

    fn generate_json(
        &self,
        request: GenerationRequest,
    ) -> impl Future<Output = Result<ProviderResponse, ProviderFailure>> + Send {
        let answer = self
            .answers
            .iter()
            .find(|(prompt, _)| *prompt == request.prompt_version)
            .map(|(_, body)| *body);
        std::future::ready(match answer {
            Some(body) => Ok(response(body)),
            None => Err(ProviderFailure::from(ProviderError::Permanent)),
        })
    }
}

pub(crate) fn routed(answers: &[(&'static str, &'static str)]) -> Arc<RoutedProvider> {
    Arc::new(routed_provider(answers))
}

pub(crate) fn routed_provider(answers: &[(&'static str, &'static str)]) -> RoutedProvider {
    RoutedProvider {
        answers: answers.to_vec(),
    }
}

pub(crate) fn response(body: &str) -> ProviderResponse {
    ProviderResponse {
        bytes: body.as_bytes().to_vec(),
        request_id: Some("scripted-ingest".to_owned()),
        usage: ProviderUsage {
            input_tokens: 20,
            output_tokens: 10,
        },
    }
}

/// An event envelope as a producer publishes it; `tenant` is omitted when `None`.
pub(crate) fn envelope(
    event_id: &str,
    event_type: &str,
    producer: &str,
    tenant: Option<&str>,
    payload: &serde_json::Value,
) -> Vec<u8> {
    let mut value = serde_json::json!({
        "event_id": event_id,
        "event_type": event_type,
        "occurred_at": "2026-08-27T06:00:00Z",
        "producer": producer,
        "aggregate_id": "social_source:018f0000-0000-7000-8000-000000000201",
        "correlation_id": "operation:018f0000-0000-7000-8000-000000000b01",
        "schema_version": 1,
        "payload": payload,
    });
    if let (Some(tenant), Some(object)) = (tenant, value.as_object_mut()) {
        object.insert("tenant_id".to_owned(), serde_json::json!(tenant));
    }
    serde_json::to_vec(&value).unwrap_or_default()
}

pub(crate) fn social_payload(captured_at: &str) -> Result<serde_json::Value, serde_json::Error> {
    let mut source: serde_json::Value = serde_json::from_str(SOCIAL)?;
    if let Some(object) = source.as_object_mut() {
        object.insert("captured_at".to_owned(), serde_json::json!(captured_at));
    }
    Ok(serde_json::json!({ "source": source }))
}

pub(crate) fn removal_payload(removed_at: &str) -> serde_json::Value {
    serde_json::json!({
        "social_source_id": "018f0000-0000-7000-8000-000000000201",
        "owner": OWNER,
        "reason": "user_requested",
        "removed_at": removed_at,
    })
}

pub(crate) fn extracted_document() -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let digest = ContentDigest {
        algorithm: DigestAlgorithm::Sha256,
        hex: DigestHex::parse(&"a".repeat(64))?,
    };
    let payload = ContentDocumentExtracted {
        document: Document {
            document_id: DocumentId::parse("018f0000-0000-7000-8000-000000000a01")?,
            source_address: DocumentAddress::parse("document:quokka-notes")?,
            content_digest: digest.clone(),
            title: Some("Quokka migration notes".to_owned()),
            language: None,
            blocks: vec![DocumentBlock::Paragraph {
                block_id: BlockId::new_v7(),
                text: "Quokkas were observed crossing the island in March.".to_owned(),
            }],
            provenance: Vec::new(),
        },
        document_blob: BlobRef {
            owner_service: BlobOwner::parse("ratatoskr-extractor")?,
            digest,
            media_type: MediaType::parse("application/json")?,
            length_bytes: 256,
        },
        operation_id: None,
        extensions: Extensions::new(),
    };
    Ok(serde_json::to_value(payload)?)
}

/// The cancel command of `operation` as Platform sends it.
pub(crate) fn cancel_command(operation: &str, tenant: &str) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&serde_json::json!({
        "command_id": uuid::Uuid::now_v7(),
        "command_type": "platform.operation.cancel_requested.v1",
        "issued_at": "2026-08-27T06:00:00Z",
        "producer": "ratatoskr-platform",
        "aggregate_id": format!("operation:{operation}"),
        "correlation_id": format!("operation:{operation}"),
        "tenant_id": tenant,
        "schema_version": 1,
        "payload": {"operation_id": operation},
    }))
}

/// A repository-analysis request for `owner`.
///
/// With `readme` the request references those bytes at the GitHub-owned README route; without it
/// the request states that the repository has no README, so no byte source is consulted.
pub(crate) fn repository_request(
    owner: &str,
    readme: Option<&[u8]>,
) -> Result<RepositoryAnalysisRequested, Box<dyn std::error::Error>> {
    let readme = match readme {
        Some(bytes) => ReadmeRevision::Present {
            content_ref: BlobRef {
                owner_service: BlobOwner::parse("ratatoskr-github")?,
                digest: ContentDigest {
                    algorithm: DigestAlgorithm::Sha256,
                    hex: DigestHex::parse(&readme_hex(bytes))?,
                },
                media_type: MediaType::parse("text/markdown")?,
                length_bytes: u64::try_from(bytes.len())?,
            },
        },
        None => ReadmeRevision::Absent {
            reason: ReadmeAbsenceReason::NotFound,
        },
    };
    Ok(RepositoryAnalysisRequested {
        owner: owner.parse::<TenantRef>()?,
        repository_id: RepositoryId::parse("018f0000-0000-7000-8000-000000000701")?,
        github_repository_numeric_id: 42,
        request_id: RepositoryAnalysisRequestId::parse("018f0000-0000-7000-8000-000000000702")?,
        source_revision: RepositoryAnalysisRevision {
            attributes_digest: repeated_digest('a')?,
            readme,
        },
        repository_attributes: RepositoryAnalysisAttributes {
            repository_full_name: RepositoryFullName::parse("owner/quokkas")?,
            description: Some("A Rust library for quokkas.".parse()?),
            primary_language: None,
        },
        requested_contract: RepositoryAnalysisContract::RepositoryAnalysis,
        idempotency_key: repeated_digest('b')?,
        extensions: Extensions::new(),
    })
}

/// The lowercase SHA-256 of `bytes`.
pub(crate) fn readme_hex(bytes: &[u8]) -> String {
    hex::encode(sha2::Sha256::digest(bytes))
}

fn repeated_digest(digit: char) -> Result<ContentDigest, Box<dyn std::error::Error>> {
    Ok(ContentDigest {
        algorithm: DigestAlgorithm::Sha256,
        hex: DigestHex::parse(&digit.to_string().repeat(64))?,
    })
}

/// The replies of one route, in the order its requests arrive; the last one repeats.
pub(crate) type Script = Vec<(u16, Vec<u8>)>;

/// One request the stub observed.
#[derive(Debug, Clone)]
pub(crate) struct StubRequest {
    pub(crate) path: String,
    pub(crate) authorization: Option<String>,
}

/// A loopback HTTP server that answers by request path: the configured status and body for a
/// known path, `404` for any other. Unlike an ordered script, a probe that arrives at an
/// unexpected moment cannot consume another route's reply.
#[derive(Debug)]
pub(crate) struct HttpStub {
    address: SocketAddr,
    requests: Arc<Mutex<Vec<StubRequest>>>,
    accept: tokio::task::JoinHandle<()>,
}

impl HttpStub {
    /// Serves `routes`, each `(path, status, body)`.
    pub(crate) async fn start(routes: Vec<(String, u16, Vec<u8>)>) -> Result<Self, std::io::Error> {
        Self::start_at(SocketAddr::from(([127, 0, 0, 1], 0)), routes).await
    }

    /// Serves `routes` on `address`, for a test that decides the port before the server exists.
    pub(crate) async fn start_at(
        address: SocketAddr,
        routes: Vec<(String, u16, Vec<u8>)>,
    ) -> Result<Self, std::io::Error> {
        Self::start_scripted_at(
            address,
            routes
                .into_iter()
                .map(|(path, status, body)| (path, vec![(status, body)]))
                .collect(),
        )
        .await
    }

    /// Serves each path from a script: the n-th request for a path gets the n-th reply, and the
    /// last reply repeats. A route that fails a few times and then recovers is one script.
    pub(crate) async fn start_scripted(
        routes: Vec<(String, Script)>,
    ) -> Result<Self, std::io::Error> {
        Self::start_scripted_at(SocketAddr::from(([127, 0, 0, 1], 0)), routes).await
    }

    async fn start_scripted_at(
        address: SocketAddr,
        routes: Vec<(String, Script)>,
    ) -> Result<Self, std::io::Error> {
        let listener = tokio::net::TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let routes: Arc<HashMap<String, Script>> = Arc::new(routes.into_iter().collect());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        let accept = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let routes = Arc::clone(&routes);
                let seen = Arc::clone(&seen);
                tokio::spawn(async move {
                    let _ignored = serve(stream, &routes, &seen).await;
                });
            }
        });
        Ok(Self {
            address,
            requests,
            accept,
        })
    }

    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    /// Every request seen so far, in arrival order.
    pub(crate) fn requests(&self) -> Vec<StubRequest> {
        self.requests
            .lock()
            .map_or_default(|requests| requests.clone())
    }

    /// How many requests asked for `path`.
    pub(crate) fn hits(&self, path: &str) -> usize {
        self.requests()
            .iter()
            .filter(|request| request.path == path)
            .count()
    }
}

impl Drop for HttpStub {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

async fn serve(
    mut stream: tokio::net::TcpStream,
    routes: &HashMap<String, Script>,
    seen: &Mutex<Vec<StubRequest>>,
) -> Result<(), std::io::Error> {
    let mut head = Vec::new();
    let mut buffer = [0_u8; 2_048];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = stream.read(&mut buffer).await?;
        if read == 0 || head.len() > 65_536 {
            return Ok(());
        }
        head.extend_from_slice(buffer.get(..read).unwrap_or_default());
    }
    let text = String::from_utf8_lossy(&head).into_owned();
    let path = text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or_default()
        .to_owned();
    let authorization = text.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.trim()
            .eq_ignore_ascii_case("authorization")
            .then(|| value.trim().to_owned())
    });
    let mut nth = 0;
    if let Ok(mut requests) = seen.lock() {
        nth = requests
            .iter()
            .filter(|request| request.path == path)
            .count();
        requests.push(StubRequest {
            path: path.clone(),
            authorization,
        });
    }
    let (status, body) = routes
        .get(&path)
        .and_then(|script| script.get(nth).or_else(|| script.last()))
        .map_or((404, Vec::new()), |(status, body)| (*status, body.clone()));
    let head = format!(
        "HTTP/1.1 {status} STUB\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&body).await?;
    stream.flush().await
}

/// A valid recap command and the digest-source route that serves its manifest.
pub(crate) struct RecapCommand {
    pub(crate) command: Vec<u8>,
    pub(crate) manifest_path: String,
    pub(crate) manifest: Vec<u8>,
}

pub(crate) fn recap_command() -> Result<RecapCommand, Box<dyn std::error::Error>> {
    let (manifest, request) = fixture_manifest_bytes(
        vec![fixture_source(901, 2, "authorized bus recap fixture")],
        "en",
        1,
    )?;
    let command = serde_json::to_vec(&serde_json::json!({
        "command_id": "018f0000-0000-7000-8000-000000000c51",
        "command_type": "knowledge.channel_digest_recap.requested.v1",
        "issued_at": "2026-08-21T10:00:01Z",
        "producer": "ratatoskr-channel-digests",
        "aggregate_id": format!("channel-digest-run:{}", request.digest_run_id),
        "correlation_id": format!("operation:{}", request.operation_id.0),
        "tenant_id": request.owner,
        "schema_version": 1,
        "payload": request,
    }))?;
    Ok(RecapCommand {
        command,
        manifest_path: manifest_path(&request.manifest_ref),
        manifest,
    })
}

/// A `conversation.added` payload whose conversation has `messages` messages of `part_bytes`
/// bytes of distinct words each, so its serialised size is about `messages * part_bytes`.
pub(crate) fn large_conversation_payload(
    messages: usize,
    part_bytes: usize,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    use std::fmt::Write as _;
    let template: serde_json::Value = serde_json::from_str(CONTRACT_CONVERSATION)?;
    let mut counter = 0_u64;
    let mut message_values = Vec::new();
    for index in 0..messages {
        let mut text = String::with_capacity(part_bytes + 16);
        while text.len() < part_bytes {
            counter += 1;
            let _ignored = write!(text, "w{counter:x} ");
        }
        text.truncate(part_bytes);
        message_values.push(serde_json::json!({
            "external_message_id": format!("msg-{:04}", index + 1),
            "author_role": if index % 2 == 0 { "user" } else { "assistant" },
            "parts": [{"part_kind": "text", "text": text}],
            "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
        }));
    }
    let conversation = ratatoskr_knowledge::test_support::archive::conversation_from_json(
        &serde_json::json!({
            "ai_conversation_id": "018f0000-0000-7000-8000-000000000403",
            "provider": "chatgpt",
            "owner": OWNER,
            "title": "A very long conversation",
            "messages": message_values,
            "content_digest": {"algorithm": "sha256", "hex": "0".repeat(64)},
            "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
        })
        .to_string(),
    )?;
    Ok(serde_json::json!({
        "import_provenance": template.get("import_provenance").cloned().ok_or("no provenance")?,
        "conversation": serde_json::to_value(&conversation)?,
    }))
}

/// A `conversation.added` payload of the one fixture conversation, presented by archive
/// `archive_id` imported at `imported_at`, whose messages are `texts` in order. The content digest
/// is the one the contract computes for those messages.
pub(crate) fn presented_conversation(
    archive_id: &str,
    imported_at: &str,
    texts: &[&str],
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let template: serde_json::Value = serde_json::from_str(CONTRACT_CONVERSATION)?;
    let messages: Vec<serde_json::Value> = texts
        .iter()
        .enumerate()
        .map(|(index, text)| {
            serde_json::json!({
                "external_message_id": format!("msg-{:04}", index + 1),
                "author_role": if index % 2 == 0 { "user" } else { "assistant" },
                "parts": [{"part_kind": "text", "text": text}],
                "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
            })
        })
        .collect();
    let conversation = ratatoskr_knowledge::test_support::archive::conversation_from_json(
        &serde_json::json!({
            "ai_conversation_id": "018f0000-0000-7000-8000-000000000403",
            "provider": "chatgpt",
            "owner": OWNER,
            "title": "Survivor fixture",
            "messages": messages,
            "content_digest": {"algorithm": "sha256", "hex": "0".repeat(64)},
            "parser_name": "chatgpt_export", "parser_version": "2026.08.1"
        })
        .to_string(),
    )?;
    let mut provenance = template
        .get("import_provenance")
        .cloned()
        .ok_or("no provenance")?;
    if let Some(object) = provenance.as_object_mut() {
        object.insert("ai_archive_id".to_owned(), serde_json::json!(archive_id));
        object.insert("imported_at".to_owned(), serde_json::json!(imported_at));
    }
    Ok(serde_json::json!({
        "import_provenance": provenance,
        "conversation": serde_json::to_value(&conversation)?,
    }))
}

/// A tombstone of a whole archive, observed at `observed_at`.
pub(crate) fn archive_tombstone(
    archive_id: &str,
    observed_at: &str,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let mut tombstone: serde_json::Value = serde_json::from_str(CONTRACT_TOMBSTONE)?;
    if let Some(object) = tombstone.as_object_mut() {
        object.insert("ai_archive_id".to_owned(), serde_json::json!(archive_id));
        object.insert(
            "subject".to_owned(),
            serde_json::json!({"subject_kind": "archive"}),
        );
        object.insert("observed_at".to_owned(), serde_json::json!(observed_at));
    }
    Ok(tombstone)
}
