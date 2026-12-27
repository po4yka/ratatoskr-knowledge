//! The way from a source, by the identity that its owner gives it, to its current analysis.

use ratatoskr_identifiers::WireTimestamp;
use serde::Serialize;
use uuid::Uuid;

use crate::stored_time::wire_time;
use crate::{AnalysisReadError, Database};

/// A family whose source has one current analysis that its owner can ask for.
///
/// An extracted document is not here: another text is another document, so its owner has no one
/// identity for a page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceFamily {
    /// A repository, by the repository id of the Catalog.
    Repository,
    /// A captured social post, by its social source id.
    Social,
    /// An archived conversation, by its conversation id.
    ArchiveConversation,
    /// An archived project, by its project id.
    ArchiveProject,
    /// A note, by the file id.
    Note,
}

impl SourceFamily {
    /// The family that an analysis names as `name`.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        [
            Self::Repository,
            Self::Social,
            Self::ArchiveConversation,
            Self::ArchiveProject,
            Self::Note,
        ]
        .into_iter()
        .find(|family| family.as_str() == name)
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Repository => "repository",
            Self::Social => "social",
            Self::ArchiveConversation => "ai_archive_conversation",
            Self::ArchiveProject => "ai_archive_project",
            Self::Note => "note",
        }
    }

    const fn contract_version(self) -> &'static str {
        match self {
            Self::Repository => "repository_analysis_v1",
            Self::Social => "social_analysis_v1",
            Self::ArchiveConversation => "archive_analysis_v1",
            Self::ArchiveProject => "archive_project_analysis_v1",
            Self::Note => "note_analysis_v1",
        }
    }

    /// The family of the waiting deliveries, and how the subject of the delivery starts. Only the
    /// two archive families share the deliveries.
    const fn delivery(self) -> (&'static str, &'static str) {
        match self {
            Self::Repository => ("repository", ""),
            Self::Social => ("social", ""),
            Self::ArchiveConversation => ("ai_archive", "ai_archive.conversation."),
            Self::ArchiveProject => ("ai_archive", "ai_archive.project."),
            Self::Note => ("notes_files", ""),
        }
    }
}

/// The analysis that search shows for a source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SourceAnalysis {
    /// The identity that search returns for this analysis.
    pub analysis_id: Uuid,
    /// The title that search shows.
    pub title: String,
    /// When the analysis was accepted, in UTC.
    pub analyzed_at: WireTimestamp,
}

/// Finds the analysis that search shows now for the source `source_id` of `tenant_ref`.
///
/// # Errors
///
/// Returns [`AnalysisReadError::Removed`] when the user removed the source from the library,
/// [`AnalysisReadError::Waits`] when the source has no analysis to show and a delivery of it waits for
/// a budget or an operator, [`AnalysisReadError::NotFound`] when there is neither, and
/// [`AnalysisReadError::Persistence`] for a database failure.
pub async fn read_source_analysis(
    database: &Database,
    tenant_ref: &str,
    family: SourceFamily,
    source_id: Uuid,
) -> Result<SourceAnalysis, AnalysisReadError> {
    let shown: Option<(Uuid, String, i64)> = sqlx::query_as(
        "select d.latest_output_id, d.title,
                (extract(epoch from o.created_at) * 1000000)::bigint
         from knowledge.search_documents d
         join knowledge.analysis_outputs o on o.output_id = d.latest_output_id
         join knowledge.analysis_runs r on r.run_id = o.run_id
         where d.tenant_ref = $1 and d.document_id = $2 and r.contract_version = $3
         order by o.created_at desc
         limit 1",
    )
    .bind(tenant_ref)
    .bind(source_id)
    .bind(family.contract_version())
    .fetch_optional(database.pool())
    .await
    .map_err(AnalysisReadError::Persistence)?;
    if let Some((analysis_id, title, analyzed_at)) = shown {
        return Ok(SourceAnalysis {
            analysis_id,
            title,
            analyzed_at: wire_time(analyzed_at).ok_or(AnalysisReadError::Integrity)?,
        });
    }
    let (deliveries, subject) = family.delivery();
    let (removed, waits): (bool, bool) = sqlx::query_as(
        "select exists (
             select 1 from knowledge.removed_sources
             where tenant_ref = $1 and source_id = $2 and family = $5
               and brought_back_at is null),
         exists (
             select 1 from knowledge.deferred_deliveries w
             left join knowledge.source_analysis_inbox i on i.event_id = w.event_id
             where w.tenant_ref = $1 and w.source_id = $2 and w.family = $3
               and starts_with(coalesce(i.subject, ''), $4))",
    )
    .bind(tenant_ref)
    .bind(source_id.to_string())
    .bind(deliveries)
    .bind(subject)
    .bind(family.as_str())
    .fetch_one(database.pool())
    .await
    .map_err(AnalysisReadError::Persistence)?;
    Err(if removed {
        AnalysisReadError::Removed
    } else if waits {
        AnalysisReadError::Waits
    } else {
        AnalysisReadError::NotFound
    })
}
