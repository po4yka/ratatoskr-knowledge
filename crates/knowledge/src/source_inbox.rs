//! Durable inbox intake for state-carried social and AI-archive source facts.

use ratatoskr_ai_archive_contracts::{
    AiArchiveProvenance, AiArchiveTombstone, AiArchiveTombstoneSubject, AiConversation,
    AiConversationAdded, AiConversationUpdated, AiProject,
};
use ratatoskr_event_envelope::{EnvelopeError, EventEnvelope, EventPayload};
use ratatoskr_identifiers::{ContentDigest, WireTimestamp};
use ratatoskr_social_contracts::SocialSourceSnapshot;

use crate::archive_repair::{
    ArchiveFact, PreviousHead, apply_delivered_repairs, remove_earlier_revisions,
};
use crate::removed_sources::admits;
use crate::social_removal::{capture_instant, removal_blocks};
use crate::user_content::{give_to_shown, wait_after_archive};
use crate::{Database, DeletionError, DeletionScope, PersistenceError, execute_deletion};

/// Complete source fact for an archived conversation, including immutable import provenance.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ArchiveConversationSource {
    /// Immutable source import evidence.
    pub provenance: AiArchiveProvenance,
    /// Current normalized conversation revision.
    pub conversation: AiConversation,
}

/// Complete source fact for an archived project, including immutable import provenance.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ArchiveProjectSource {
    /// Immutable source import evidence.
    pub provenance: AiArchiveProvenance,
    /// Current normalized project revision.
    pub project: AiProject,
    /// Digest of the canonical normalized project representation.
    pub content_digest: ContentDigest,
}

/// Result of claiming one at-least-once source delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceInboxAdmission {
    /// A new delivery became the current source head.
    AcceptedCurrent,
    /// A new but delayed delivery was retained without regressing the current head.
    AcceptedHistorical,
    /// The exact delivery was already claimed.
    Duplicate,
    /// An authoritative tombstone is newer than this revision, or the user removed the source from the
    /// library. Then nothing of the delivery is stored.
    Tombstoned,
}

/// Safe source-inbox failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SourceInboxError {
    /// Knowledge-owned durable state could not be written.
    #[error(transparent)]
    Persistence(#[from] PersistenceError),
    /// A contract snapshot could not be encoded for durable storage.
    #[error("the source snapshot could not be encoded")]
    Encode(#[source] serde_json::Error),
    /// An archive payload contradicted its immutable import provenance.
    #[error("the archive source fact contradicted its import provenance")]
    InvalidArchiveFact,
    /// A tombstone named a subject that belongs only to another owner.
    #[error("the tombstone names a subject that belongs to another owner")]
    ForeignSubject,
    /// The durable deletion of derived state failed.
    #[error(transparent)]
    Deletion(#[from] DeletionError),
    /// The envelope is not a supported AI-archive conversation lifecycle fact.
    #[error("the archive event could not be decoded")]
    Envelope(#[from] EnvelopeError),
}

impl SourceInboxError {
    /// Whether the same delivery can never be claimed, however often it is retried.
    ///
    /// An undecodable envelope, a snapshot that cannot be encoded and an archive fact that
    /// contradicts its provenance are properties of the delivery. Storage and deletion failures
    /// are permanent only when the schema cannot represent the input.
    #[must_use]
    pub const fn is_permanent(&self) -> bool {
        match self {
            Self::Persistence(error) => error.is_permanent(),
            Self::Deletion(error) => error.is_permanent(),
            Self::Encode(_)
            | Self::InvalidArchiveFact
            | Self::ForeignSubject
            | Self::Envelope(_) => true,
        }
    }
}

/// Consumer that claims social and AI-archive source facts before analysis scheduling.
#[derive(Debug)]
pub struct SourceInbox<'a> {
    pub(crate) database: &'a Database,
}

impl<'a> SourceInbox<'a> {
    /// Creates an inbox consumer over Knowledge-owned storage.
    #[must_use]
    pub const fn new(database: &'a Database) -> Self {
        Self { database }
    }

    /// Claims a captured or updated social snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`SourceInboxError`] when the delivery cannot be persisted.
    pub async fn accept_social(
        &self,
        event_id: uuid::Uuid,
        subject: &str,
        snapshot: &SocialSourceSnapshot,
    ) -> Result<SourceInboxAdmission, SourceInboxError> {
        self.accept_post(event_id, subject, snapshot, false).await
    }

    /// Claims a post. `sent` says that the user sent its link, which brings a removed post back.
    pub(crate) async fn accept_post(
        &self,
        event_id: uuid::Uuid,
        subject: &str,
        snapshot: &SocialSourceSnapshot,
        sent: bool,
    ) -> Result<SourceInboxAdmission, SourceInboxError> {
        self.accept(Delivery {
            sent: sent.then(|| capture_instant(event_id, snapshot.captured_at)),
            event_id,
            subject,
            family: "social",
            tenant_ref: snapshot.owner.to_string(),
            archive_id: None,
            source_id: snapshot.social_source_id.to_string(),
            content_digest_hex: snapshot.content_digest.hex.to_string(),
            observed_at: snapshot.captured_at,
            snapshot: serde_json::to_value(snapshot).map_err(SourceInboxError::Encode)?,
        })
        .await
    }

    /// Reports whether `event_id` is the delivery that is the current head of its source.
    ///
    /// # Errors
    ///
    /// Returns [`SourceInboxError`] when the head cannot be read.
    pub async fn is_current_head(&self, event_id: uuid::Uuid) -> Result<bool, SourceInboxError> {
        let head: bool = sqlx::query_scalar(
            "select exists (
                 select 1 from knowledge.source_analysis_heads where inbox_event_id = $1
             )",
        )
        .bind(event_id)
        .fetch_one(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        Ok(head)
    }

    /// Claims an AI conversation added or updated source fact.
    ///
    /// # Errors
    ///
    /// Returns [`SourceInboxError`] when the delivery cannot be persisted.
    pub async fn accept_ai_conversation(
        &self,
        event_id: uuid::Uuid,
        subject: &str,
        provenance: &AiArchiveProvenance,
        conversation: &AiConversation,
    ) -> Result<SourceInboxAdmission, SourceInboxError> {
        provenance
            .validate_conversation(conversation)
            .map_err(|_| SourceInboxError::InvalidArchiveFact)?;
        conversation
            .verify_content_digest()
            .map_err(|_| SourceInboxError::InvalidArchiveFact)?;
        let source = ArchiveConversationSource {
            provenance: provenance.clone(),
            conversation: conversation.clone(),
        };
        self.accept(Delivery {
            sent: None,
            event_id,
            subject,
            family: "ai_archive",
            tenant_ref: provenance.owner.to_string(),
            archive_id: Some(provenance.ai_archive_id.to_string()),
            source_id: conversation.ai_conversation_id.to_string(),
            content_digest_hex: conversation.content_digest.hex.to_string(),
            observed_at: provenance.imported_at,
            snapshot: serde_json::to_value(source).map_err(SourceInboxError::Encode)?,
        })
        .await
    }

    /// Claims one published AI-archive conversation envelope.
    ///
    /// # Errors
    ///
    /// Returns [`SourceInboxError`] when the event is not a supported conversation lifecycle
    /// fact, provenance disagrees with its subject, or durable admission fails.
    pub async fn accept_ai_envelope(
        &self,
        envelope: &EventEnvelope,
    ) -> Result<SourceInboxAdmission, SourceInboxError> {
        let event_id = envelope.event_id.0;
        let subject = envelope.event_type.to_wire();
        match subject.as_str() {
            AiConversationAdded::EVENT_TYPE => {
                let payload = envelope.payload_as::<AiConversationAdded>()?;
                payload
                    .validate()
                    .map_err(|_| SourceInboxError::InvalidArchiveFact)?;
                self.accept_ai_conversation(
                    event_id,
                    &subject,
                    &payload.import_provenance,
                    &payload.conversation,
                )
                .await
            }
            AiConversationUpdated::EVENT_TYPE => {
                let payload = envelope.payload_as::<AiConversationUpdated>()?;
                payload
                    .validate()
                    .map_err(|_| SourceInboxError::InvalidArchiveFact)?;
                self.accept_ai_conversation(
                    event_id,
                    &subject,
                    &payload.import_provenance,
                    &payload.conversation,
                )
                .await
            }
            _ => Err(EnvelopeError::PayloadType {
                expected: AiConversationAdded::EVENT_TYPE,
                found: subject,
            }
            .into()),
        }
    }

    /// Claims an AI project added or updated source fact.
    ///
    /// # Errors
    ///
    /// Returns [`SourceInboxError`] when the delivery cannot be persisted.
    pub async fn accept_ai_project(
        &self,
        event_id: uuid::Uuid,
        subject: &str,
        provenance: &AiArchiveProvenance,
        project: &AiProject,
        content_digest: &ContentDigest,
    ) -> Result<SourceInboxAdmission, SourceInboxError> {
        provenance
            .validate_project(project)
            .map_err(|_| SourceInboxError::InvalidArchiveFact)?;
        self.accept(Delivery {
            sent: None,
            event_id,
            subject,
            family: "ai_archive",
            tenant_ref: provenance.owner.to_string(),
            archive_id: Some(provenance.ai_archive_id.to_string()),
            source_id: project.ai_project_id.to_string(),
            content_digest_hex: content_digest.hex.to_string(),
            observed_at: provenance.imported_at,
            snapshot: serde_json::to_value(ArchiveProjectSource {
                provenance: provenance.clone(),
                project: project.clone(),
                content_digest: content_digest.clone(),
            })
            .map_err(SourceInboxError::Encode)?,
        })
        .await
    }

    /// Claims an authoritative archive tombstone without creating a new source head.
    ///
    /// # Errors
    ///
    /// Returns [`SourceInboxError`] when the delivery cannot be persisted.
    pub async fn accept_ai_tombstone(
        &self,
        event_id: uuid::Uuid,
        subject: &str,
        tombstone: &AiArchiveTombstone,
    ) -> Result<SourceInboxAdmission, SourceInboxError> {
        let (source_id, deletion_scope) = match &tombstone.subject {
            AiArchiveTombstoneSubject::Archive => (
                tombstone.ai_archive_id.to_string(),
                DeletionScope::Archive {
                    tenant_ref: tombstone.owner.to_string(),
                    ai_archive_id: tombstone.ai_archive_id.to_string(),
                },
            ),
            AiArchiveTombstoneSubject::Conversation { ai_conversation_id } => (
                ai_conversation_id.to_string(),
                DeletionScope::Source {
                    tenant_ref: tombstone.owner.to_string(),
                    owner_context: "ratatoskr-knowledge".to_owned(),
                    source_document_id: ai_conversation_id.to_string(),
                },
            ),
            AiArchiveTombstoneSubject::Project { ai_project_id } => (
                ai_project_id.to_string(),
                DeletionScope::Source {
                    tenant_ref: tombstone.owner.to_string(),
                    owner_context: "ratatoskr-knowledge".to_owned(),
                    source_document_id: ai_project_id.to_string(),
                },
            ),
            AiArchiveTombstoneSubject::Artifact {
                external_artifact_id,
            } => (
                external_artifact_id.to_string(),
                DeletionScope::Source {
                    tenant_ref: tombstone.owner.to_string(),
                    owner_context: "ratatoskr-knowledge".to_owned(),
                    source_document_id: external_artifact_id.to_string(),
                },
            ),
        };
        let delivery = Delivery {
            sent: None,
            event_id,
            subject,
            family: "ai_archive",
            tenant_ref: tombstone.owner.to_string(),
            archive_id: Some(tombstone.ai_archive_id.to_string()),
            source_id,
            content_digest_hex: tombstone.evidence_ref.digest.hex.to_string(),
            observed_at: tombstone.observed_at,
            snapshot: serde_json::to_value(tombstone).map_err(SourceInboxError::Encode)?,
        };
        let mut transaction = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        if subject_belongs_only_to_another_tenant(&mut transaction, &deletion_scope).await? {
            transaction
                .rollback()
                .await
                .map_err(PersistenceError::Query)?;
            return Err(SourceInboxError::ForeignSubject);
        }
        let duplicate: bool = sqlx::query_scalar(
            "select exists (select 1 from knowledge.source_analysis_inbox where event_id = $1)",
        )
        .bind(event_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        if duplicate {
            transaction
                .commit()
                .await
                .map_err(PersistenceError::Query)?;
            return Ok(SourceInboxAdmission::Duplicate);
        }
        if !insert_receipt(&mut transaction, &delivery).await? {
            transaction
                .commit()
                .await
                .map_err(PersistenceError::Query)?;
            return Ok(SourceInboxAdmission::Duplicate);
        }
        record_tombstone(&mut transaction, event_id, tombstone).await?;
        delete_subject(&mut transaction, event_id, tombstone, &deletion_scope).await?;
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        Ok(SourceInboxAdmission::AcceptedCurrent)
    }

    /// Deletes up to `limit` deliveries that were claimed more than `age` ago and that nothing needs
    /// any more, and returns how many.
    ///
    /// The head of a source stays, because its analysis reads the stored snapshot. A delivery that
    /// waits in the database stays, because its handler has to know it again. The receipt of a
    /// tombstone stays, because its producer repeats it until it sees the acknowledgement. What the
    /// user kept on a conversation that no repair brought back goes, and is counted too. `age`
    /// must exceed the 7 days for which the streams keep a message.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the delete fails.
    pub async fn delete_old(
        &self,
        age: std::time::Duration,
        limit: u32,
    ) -> Result<u64, PersistenceError> {
        let mut deleted = 0;
        for statement in [
            "with old as materialized (
                 select i.event_id from knowledge.source_analysis_inbox i
                 where i.accepted_at < now() - make_interval(secs => $1::double precision)
                   and i.subject <> 'ai_archive.subject.tombstoned.v1'
                   and not exists (select 1 from knowledge.source_analysis_heads h
                                   where h.inbox_event_id = i.event_id)
                   and not exists (select 1 from knowledge.deferred_deliveries w
                                   where w.event_id = i.event_id)
                 limit $2 for update skip locked)
             delete from knowledge.source_analysis_inbox gone using old
             where gone.event_id = old.event_id",
            "with old as materialized (
                 select event_id from knowledge.ai_archive_object_inbox
                 where accepted_at < now() - make_interval(secs => $1::double precision)
                 limit $2 for update skip locked)
             delete from knowledge.ai_archive_object_inbox gone using old
             where gone.event_id = old.event_id",
            // A repair after an archive deletion is not older than the messages of the streams.
            "with old as materialized (
                 select w.tenant_ref, w.source_id from knowledge.waiting_sources w
                 where w.waiting_since < now() - make_interval(secs => $1::double precision)
                   and not exists (select 1 from knowledge.source_analysis_heads h
                                   where h.tenant_ref = w.tenant_ref and h.source_id = w.source_id)
                 limit $2 for update skip locked)
             delete from knowledge.waiting_sources gone using old
             where gone.tenant_ref = old.tenant_ref and gone.source_id = old.source_id",
        ] {
            deleted += sqlx::query(statement)
                .bind(age.as_secs_f64())
                .bind(i64::from(limit))
                .execute(self.database.pool())
                .await
                .map_err(PersistenceError::Query)?
                .rows_affected();
        }
        Ok(deleted)
    }

    /// Loads one social snapshot after durable inbox admission.
    ///
    /// # Errors
    ///
    /// Returns [`SourceInboxError`] if the delivery is absent, belongs to another family, or
    /// the owned snapshot can no longer be decoded as its published contract.
    pub async fn social_snapshot(
        &self,
        event_id: uuid::Uuid,
    ) -> Result<SocialSourceSnapshot, SourceInboxError> {
        self.snapshot(event_id, "social").await
    }

    /// The delivery that holds the current revision of the post of `snapshot`, with that revision.
    /// There is none when the post was removed.
    ///
    /// # Errors
    ///
    /// Returns [`SourceInboxError`] when the head cannot be read or decoded.
    pub(crate) async fn social_head(
        &self,
        snapshot: &SocialSourceSnapshot,
    ) -> Result<Option<(uuid::Uuid, SocialSourceSnapshot)>, SourceInboxError> {
        let head: Option<(uuid::Uuid, serde_json::Value)> = sqlx::query_as(
            "select i.event_id, i.snapshot from knowledge.source_analysis_heads h
             join knowledge.source_analysis_inbox i on i.event_id = h.inbox_event_id
             where h.family = 'social' and h.tenant_ref = $1 and h.source_id = $2",
        )
        .bind(snapshot.owner.to_string())
        .bind(snapshot.social_source_id.to_string())
        .fetch_optional(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        head.map(|(event_id, current)| Ok((event_id, serde_json::from_value(current)?)))
            .transpose()
            .map_err(SourceInboxError::Encode)
    }

    /// Loads one archive conversation after durable inbox admission.
    ///
    /// # Errors
    ///
    /// Returns [`SourceInboxError`] if the delivery is absent, belongs to another family, or
    /// the owned snapshot can no longer be decoded as its published contract.
    pub async fn archive_conversation(
        &self,
        event_id: uuid::Uuid,
    ) -> Result<ArchiveConversationSource, SourceInboxError> {
        self.snapshot(event_id, "ai_archive").await
    }

    /// Loads one archive project after durable inbox admission.
    ///
    /// # Errors
    ///
    /// Returns [`SourceInboxError`] if the delivery is absent, belongs to another family, or
    /// the owned snapshot can no longer be decoded as its published contract.
    pub async fn archive_project(
        &self,
        event_id: uuid::Uuid,
    ) -> Result<ArchiveProjectSource, SourceInboxError> {
        self.snapshot(event_id, "ai_archive").await
    }

    async fn accept(
        &self,
        delivery: Delivery<'_>,
    ) -> Result<SourceInboxAdmission, SourceInboxError> {
        let mut transaction = self
            .database
            .pool()
            .begin()
            .await
            .map_err(PersistenceError::Query)?;
        if !admits(
            &mut transaction,
            &delivery.tenant_ref,
            &delivery.source_id,
            delivery.sent,
        )
        .await
        .map_err(PersistenceError::Query)?
        {
            return Ok(SourceInboxAdmission::Tombstoned);
        }
        let blocked = match delivery.family {
            "ai_archive" => tombstone_blocks(&mut transaction, &delivery).await?,
            "social" => {
                let made = capture_instant(delivery.event_id, delivery.observed_at);
                removal_blocks(
                    &mut transaction,
                    &delivery.tenant_ref,
                    &delivery.source_id,
                    made,
                )
                .await?
            }
            _ => false,
        };
        if !insert_receipt(&mut transaction, &delivery).await? {
            transaction
                .commit()
                .await
                .map_err(PersistenceError::Query)?;
            return Ok(SourceInboxAdmission::Duplicate);
        }
        if blocked {
            transaction
                .commit()
                .await
                .map_err(PersistenceError::Query)?;
            return Ok(SourceInboxAdmission::Tombstoned);
        }
        let previous: Option<PreviousHead> = sqlx::query_as(
            "select inbox_event_id, content_digest_hex from knowledge.source_analysis_heads
             where family = $1 and tenant_ref = $2 and source_id = $3 for update",
        )
        .bind(delivery.family)
        .bind(&delivery.tenant_ref)
        .bind(&delivery.source_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PersistenceError::Query)?;
        // A post without a text has nothing to analyse, so it never takes the place of one with a
        // text; an archive fact has no text member. Then the event id decides, which the producer
        // mints when it writes the fact. The time of a post does not, because it can come from the
        // clock of a browser. The import time of an archive does not, because a fact that repairs a
        // conversation after a deletion names the earliest archive that is left.
        let updated = sqlx::query(
            "insert into knowledge.source_analysis_heads
                 (family, tenant_ref, source_id, content_digest_hex, observed_at, inbox_event_id)
             values ($1, $2, $3, $4, $5::timestamptz, $6)
             on conflict (family, tenant_ref, source_id) do update set
                 content_digest_hex = excluded.content_digest_hex, observed_at = excluded.observed_at,
                 inbox_event_id = excluded.inbox_event_id
             where ((select coalesce(i.snapshot ->> 'text', '') ~ '\\S'
                     from knowledge.source_analysis_inbox i
                     where i.event_id = excluded.inbox_event_id),
                    excluded.inbox_event_id)
                 > ((select coalesce(i.snapshot ->> 'text', '') ~ '\\S'
                     from knowledge.source_analysis_inbox i
                     where i.event_id = knowledge.source_analysis_heads.inbox_event_id),
                    knowledge.source_analysis_heads.inbox_event_id)",
        )
        .bind(delivery.family).bind(&delivery.tenant_ref).bind(&delivery.source_id).bind(&delivery.content_digest_hex)
        .bind(delivery.observed_at.to_string()).bind(delivery.event_id)
        .execute(&mut *transaction).await.map_err(PersistenceError::Query)?;
        let current = updated.rows_affected() == 1;
        if delivery.family == "ai_archive" {
            let title = ["/conversation/title", "/project/title"]
                .iter()
                .find_map(|path| delivery.snapshot.pointer(path)?.as_str());
            let fact = ArchiveFact {
                event_id: delivery.event_id,
                tenant_ref: &delivery.tenant_ref,
                source_id: &delivery.source_id,
                digest_hex: &delivery.content_digest_hex,
                title,
                imported_at: delivery.observed_at,
            };
            remove_earlier_revisions(&mut transaction, previous, &fact, current).await?;
        }
        transaction
            .commit()
            .await
            .map_err(PersistenceError::Query)?;
        Ok(if current {
            SourceInboxAdmission::AcceptedCurrent
        } else {
            SourceInboxAdmission::AcceptedHistorical
        })
    }
}

/// Deletes what a tombstone names. After an archive, what the user keeps on its sources waits for
/// their repairs, and those that were delivered before the tombstone are applied.
async fn delete_subject(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    event_id: uuid::Uuid,
    tombstone: &AiArchiveTombstone,
    scope: &DeletionScope,
) -> Result<(), SourceInboxError> {
    let DeletionScope::Archive {
        tenant_ref,
        ai_archive_id,
    } = scope
    else {
        execute_deletion(transaction, scope).await?;
        return Ok(());
    };
    wait_after_archive(transaction, tenant_ref, ai_archive_id)
        .await
        .map_err(PersistenceError::Query)?;
    execute_deletion(transaction, scope).await?;
    apply_delivered_repairs(transaction, event_id, tenant_ref, tombstone.observed_at).await?;
    give_to_shown(transaction, tenant_ref)
        .await
        .map_err(PersistenceError::Query)?;
    Ok(())
}

async fn subject_belongs_only_to_another_tenant(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    scope: &DeletionScope,
) -> Result<bool, SourceInboxError> {
    let (known, owned): (bool, bool) = match scope {
        DeletionScope::Archive {
            tenant_ref,
            ai_archive_id,
        } => {
            sqlx::query_as(
                "select
                 exists(select 1 from knowledge.source_refs where ai_archive_id = $1),
                 exists(select 1 from knowledge.source_refs
                        where ai_archive_id = $1 and tenant_ref = $2)",
            )
            .bind(ai_archive_id)
            .bind(tenant_ref)
            .fetch_one(&mut **transaction)
            .await
        }
        DeletionScope::Source {
            tenant_ref,
            owner_context,
            source_document_id,
        } => {
            sqlx::query_as(
                "select
                 exists(select 1 from knowledge.source_refs
                        where owner_context = $1 and source_document_id = $2),
                 exists(select 1 from knowledge.source_refs
                        where owner_context = $1 and source_document_id = $2 and tenant_ref = $3)
                 or exists(select 1 from knowledge.waiting_sources
                           where tenant_ref = $3 and source_id = $2)",
            )
            .bind(owner_context)
            .bind(source_document_id)
            .bind(tenant_ref)
            .fetch_one(&mut **transaction)
            .await
        }
        DeletionScope::Tenant { .. } => return Ok(false),
    }
    .map_err(PersistenceError::Query)?;
    Ok(known && !owned)
}

async fn tombstone_blocks(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    delivery: &Delivery<'_>,
) -> Result<bool, SourceInboxError> {
    let blocked: bool = sqlx::query_scalar(
        "select exists (
                 select 1 from knowledge.ai_archive_tombstones
                 where tenant_ref = $1 and (
                       (subject_kind = 'archive' and archive_id = $2)
                    or (subject_kind in ('conversation', 'project', 'artifact') and subject_id = $3)
                 ) and observed_at >= $4::timestamptz
             )",
    )
    .bind(&delivery.tenant_ref)
    .bind(delivery.archive_id.as_deref().unwrap_or_default())
    .bind(&delivery.source_id)
    .bind(delivery.observed_at.to_string())
    .fetch_one(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    Ok(blocked)
}

fn tombstone_subject_parts(subject: &AiArchiveTombstoneSubject) -> (&'static str, Option<String>) {
    match subject {
        AiArchiveTombstoneSubject::Archive => ("archive", None),
        AiArchiveTombstoneSubject::Conversation { ai_conversation_id } => {
            ("conversation", Some(ai_conversation_id.to_string()))
        }
        AiArchiveTombstoneSubject::Project { ai_project_id } => {
            ("project", Some(ai_project_id.to_string()))
        }
        AiArchiveTombstoneSubject::Artifact {
            external_artifact_id,
        } => ("artifact", Some(external_artifact_id.to_string())),
    }
}

async fn record_tombstone(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    event_id: uuid::Uuid,
    tombstone: &AiArchiveTombstone,
) -> Result<(), SourceInboxError> {
    let (subject_kind, subject_id) = tombstone_subject_parts(&tombstone.subject);
    sqlx::query(
        "insert into knowledge.ai_archive_tombstones
             (event_id, tenant_ref, archive_id, subject_kind, subject_id, observed_at)
         values ($1, $2, $3, $4, $5, $6::timestamptz)",
    )
    .bind(event_id)
    .bind(tombstone.owner.to_string())
    .bind(tombstone.ai_archive_id.to_string())
    .bind(subject_kind)
    .bind(subject_id)
    .bind(tombstone.observed_at.to_string())
    .execute(&mut **transaction)
    .await
    .map_err(PersistenceError::Query)?;
    Ok(())
}

async fn insert_receipt(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    delivery: &Delivery<'_>,
) -> Result<bool, SourceInboxError> {
    let inserted = sqlx::query_scalar::<_, uuid::Uuid>(
            "insert into knowledge.source_analysis_inbox
                 (event_id, subject, family, tenant_ref, archive_id, source_id, content_digest_hex, observed_at, snapshot)
             values ($1, $2, $3, $4, $5, $6, $7, $8::timestamptz, $9)
             on conflict (event_id) do nothing returning event_id",
        )
        .bind(delivery.event_id)
        .bind(delivery.subject)
        .bind(delivery.family)
        .bind(&delivery.tenant_ref)
        .bind(&delivery.archive_id)
        .bind(&delivery.source_id)
        .bind(&delivery.content_digest_hex)
        .bind(delivery.observed_at.to_string())
        .bind(&delivery.snapshot)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(PersistenceError::Query)?;
    Ok(inserted.is_some())
}

impl SourceInbox<'_> {
    async fn snapshot<T: serde::de::DeserializeOwned>(
        &self,
        event_id: uuid::Uuid,
        family: &str,
    ) -> Result<T, SourceInboxError> {
        let snapshot: Option<serde_json::Value> = sqlx::query_scalar(
            "select snapshot from knowledge.source_analysis_inbox where event_id = $1 and family = $2",
        )
        .bind(event_id)
        .bind(family)
        .fetch_optional(self.database.pool())
        .await
        .map_err(PersistenceError::Query)?;
        serde_json::from_value(snapshot.ok_or(PersistenceError::InvalidSource)?)
            .map_err(SourceInboxError::Encode)
    }
}

#[derive(Debug)]
struct Delivery<'a> {
    /// When the user sent the source, for a fact that the user asked for.
    sent: Option<jiff::Timestamp>,
    event_id: uuid::Uuid,
    subject: &'a str,
    family: &'a str,
    tenant_ref: String,
    archive_id: Option<String>,
    source_id: String,
    content_digest_hex: String,
    observed_at: WireTimestamp,
    snapshot: serde_json::Value,
}
