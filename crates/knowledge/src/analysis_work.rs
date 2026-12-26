//! Which of the two spend limits of the analysis pays for a call.

use ratatoskr_event_envelope::{EventEnvelope, EventPayload as _};
use ratatoskr_social_contracts::{
    AcquisitionMethod, SocialSourceCaptured, SocialSourceSnapshot, SocialSourceUpdated,
};

/// The kind of work that an analysis is. Each kind has its own spend limit, so a large import does
/// not use the money that a new link needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AnalysisWork {
    /// Something that the user sent, wrote or asked for.
    #[default]
    New,
    /// A question of a user about the own library. It spends the limit of the new work, and the ledger
    /// keeps it apart.
    Question,
    /// An item of an import or of an account synchronization, which nobody waits for.
    Archive,
}

impl AnalysisWork {
    /// The kind of the delivery `envelope`, decided from the fact alone. This is the only place that
    /// decides it.
    ///
    /// Archive work is every AI archive fact, and a post of an import or an account synchronization
    /// that no user waits for. Everything else is new, also a repository request: it does not say
    /// whether a user asked for it, and a link that a user sent must never count as an archive.
    #[must_use]
    pub fn of(envelope: &EventEnvelope) -> Self {
        let event_type = envelope.event_type.to_wire();
        let post = match event_type.as_str() {
            SocialSourceCaptured::EVENT_TYPE => envelope
                .payload_as::<SocialSourceCaptured>()
                .ok()
                .filter(|fact| fact.operation_id.is_none())
                .map(|fact| fact.source),
            SocialSourceUpdated::EVENT_TYPE => envelope
                .payload_as::<SocialSourceUpdated>()
                .ok()
                .filter(|fact| fact.operation_id.is_none())
                .map(|fact| fact.source),
            _ => None,
        };
        if event_type.starts_with("ai_archive.") || post.as_ref().is_some_and(is_archived) {
            Self::Archive
        } else {
            Self::New
        }
    }

    /// The closed name for storage.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::New => "new",
            Self::Question => "question",
            Self::Archive => "archive",
        }
    }
}

/// Whether an import or a synchronization brought `post`, and not the user.
const fn is_archived(post: &SocialSourceSnapshot) -> bool {
    matches!(
        post.acquisition,
        AcquisitionMethod::DataExport | AcquisitionMethod::OfficialApi
    )
}
