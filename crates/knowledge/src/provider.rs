use std::collections::VecDeque;
use std::future::{Future, ready};
use std::sync::{Arc, Mutex};

use crate::{BudgetCeiling, DeferReason, GenerationRequest};

/// Safe bounded token usage reported by a provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderUsage {
    /// Provider-counted input tokens.
    pub input_tokens: u64,
    /// Provider-counted output tokens.
    pub output_tokens: u64,
}

/// Raw provider response plus safe transport facts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderResponse {
    /// Raw response bytes, still untrusted.
    pub bytes: Vec<u8>,
    /// Provider request identity when available.
    pub request_id: Option<String>,
    /// Bounded provider token usage.
    pub usage: ProviderUsage,
}

/// Safe provider failure classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ProviderError {
    /// The call may be retried within the shared call budget.
    #[error("the provider failed transiently")]
    Transient,
    /// The call must not be retried.
    #[error("the provider failed permanently")]
    Permanent,
    /// The configured spend budget refuses further provider calls.
    #[error("the provider spend budget is exhausted")]
    BudgetExhausted,
    /// The call is larger than a whole configured ceiling, so only a higher ceiling admits it.
    #[error("the call is larger than a whole spend ceiling")]
    AboveCeiling,
    /// The provider refused the call for a reason only an operator can fix: a rejected
    /// credential, an exhausted balance or a withdrawn model.
    #[error("the provider needs an operator action")]
    OperatorAction,
    /// The output bound cut the answer off. The same call would be cut off again, so it waits for
    /// another setting.
    #[error("the output bound cut off the answer of the provider")]
    OutputTruncated,
    /// The deterministic script has no outcome left.
    #[error("the scripted provider is exhausted")]
    Exhausted,
    /// The deterministic fake's internal lock was poisoned.
    #[error("the scripted provider failed internally")]
    Internal,
}

impl ProviderError {
    /// Whether a later delivery of the same input can never succeed after this failure.
    ///
    /// A transient failure, a spend-budget refusal and an operator-fixable refusal are worth
    /// another delivery: the budget is a daily and monthly window that clears at its rollover or
    /// when the operator raises the ceiling, and a rejected credential, an empty balance or a
    /// withdrawn model is fixed by the operator, so waiting is the remedy and losing the capture
    /// is not (XR-021 CONTRACTS.md R4-05 rule 1 and R5-08 rule 1). An answer that the output bound cut
    /// off is fixed by a setting, and the text is not at fault. Every other failure is
    /// recorded on the run as a permanent one, and a run that failed permanently reports that
    /// failure again on every later drive instead of calling the provider.
    #[must_use]
    pub const fn is_permanent(&self) -> bool {
        !matches!(
            self,
            Self::Transient
                | Self::BudgetExhausted
                | Self::AboveCeiling
                | Self::OperatorAction
                | Self::OutputTruncated
        )
    }

    /// What a call waits for when it was refused by something without a near end: the next window
    /// of a spent budget, an operator, or another output bound.
    #[must_use]
    pub const fn defer_reason(&self) -> Option<DeferReason> {
        match self {
            Self::BudgetExhausted => Some(DeferReason::Budget),
            Self::AboveCeiling => Some(DeferReason::Ceiling),
            Self::OperatorAction => Some(DeferReason::Operator),
            Self::OutputTruncated => Some(DeferReason::OutputTruncated),
            _ => None,
        }
    }
}

/// Closed transport-failure vocabulary safe for durable attempt records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProviderFailureClass {
    /// The call deadline elapsed before a complete response.
    Timeout,
    /// Connection-level fault before an HTTP status existed.
    Network,
    /// The provider asked the caller to slow down.
    RateLimited,
    /// A server-side fault outside Knowledge's control.
    ServerError,
    /// Authorization to the provider failed.
    AuthError,
    /// The provider account has no balance left.
    PaymentRequired,
    /// The provider does not serve the configured model.
    ModelUnavailable,
    /// Knowledge sent something the provider rejects permanently.
    RequestInvalid,
    /// The response exceeded the configured byte cap.
    SizeLimit,
    /// The durable spend ledger refused or ended this call.
    BudgetExhausted,
    /// The provider stopped at the output token bound before the answer was complete.
    OutputTruncated,
    /// The provider stopped far below the output token bound, so another try can be complete.
    ProviderTruncated,
    /// No transport classification exists, as with scripted outcomes.
    Unclassified,
}

impl ProviderFailureClass {
    /// Returns the stable database spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Network => "network",
            Self::RateLimited => "rate_limited",
            Self::ServerError => "server_error",
            Self::AuthError => "auth_error",
            Self::PaymentRequired => "payment_required",
            Self::ModelUnavailable => "model_unavailable",
            Self::RequestInvalid => "request_invalid",
            Self::SizeLimit => "size_limit",
            Self::BudgetExhausted => "budget_exhausted",
            Self::OutputTruncated => "output_truncated",
            Self::ProviderTruncated => "provider_truncated",
            Self::Unclassified => "unclassified",
        }
    }
}

/// One failed provider call with its bounded classification facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{error}")]
pub struct ProviderFailure {
    /// Retry classification used by the pipeline call budget.
    pub error: ProviderError,
    /// Closed vocabulary recorded on the attempt row.
    pub class: ProviderFailureClass,
    /// Observed HTTP status when one exists.
    pub http_status: Option<u16>,
    /// The ceiling that refused the call, when the spend ledger did.
    pub ceiling: Option<BudgetCeiling>,
    /// The tokens that the provider counted for the failed call, when it said so.
    pub usage: Option<ProviderUsage>,
}

impl ProviderFailure {
    /// Builds a failure without transport facts.
    #[must_use]
    pub const fn unclassified(error: ProviderError) -> Self {
        Self {
            error,
            class: ProviderFailureClass::Unclassified,
            http_status: None,
            ceiling: None,
            usage: None,
        }
    }

    /// Reports whether the provider can bill the failed call: it answered with success, or it got the
    /// request and Knowledge did not wait for the end.
    #[must_use]
    pub const fn may_be_billed(&self) -> bool {
        matches!(
            self.class,
            ProviderFailureClass::Timeout | ProviderFailureClass::SizeLimit
        ) || matches!(self.http_status, Some(200..=299))
    }

    /// Reports whether an adapter may repeat the request inside one call: the fault passes, and the
    /// provider bills nothing for the request that failed.
    #[must_use]
    pub(crate) const fn is_free_to_repeat(self) -> bool {
        matches!(
            self.class,
            ProviderFailureClass::Network
                | ProviderFailureClass::RateLimited
                | ProviderFailureClass::ServerError
        ) && !self.may_be_billed()
    }

    /// Reports whether the failure concerns the provider or the account and not the request, so that
    /// another request would fail in the same way now.
    #[must_use]
    pub const fn concerns_every_request(&self) -> bool {
        matches!(
            self.class,
            ProviderFailureClass::Network
                | ProviderFailureClass::RateLimited
                | ProviderFailureClass::AuthError
                | ProviderFailureClass::PaymentRequired
                | ProviderFailureClass::ModelUnavailable
                | ProviderFailureClass::BudgetExhausted
        )
    }

    /// Reports whether the pipeline may retry within its shared call budget.
    ///
    /// A spend-budget refusal and an operator-fixable refusal are not transient in this sense: a
    /// second call in the same drive would be refused too.
    #[must_use]
    pub const fn is_transient(&self) -> bool {
        matches!(self.error, ProviderError::Transient)
    }

    /// Reports whether a later delivery of the same input can succeed after this failure.
    #[must_use]
    pub const fn is_recoverable(&self) -> bool {
        !self.error.is_permanent()
    }
}

impl From<ProviderError> for ProviderFailure {
    fn from(error: ProviderError) -> Self {
        Self {
            class: match error {
                ProviderError::BudgetExhausted | ProviderError::AboveCeiling => {
                    ProviderFailureClass::BudgetExhausted
                }
                ProviderError::OutputTruncated => ProviderFailureClass::OutputTruncated,
                _ => ProviderFailureClass::Unclassified,
            },
            ..Self::unclassified(error)
        }
    }
}

/// Adapter and model identity declared by every provider implementation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderIdentity {
    /// Bounded adapter name recorded on attempts.
    pub provider: String,
    /// Concrete upstream model id recorded on attempts.
    pub model: String,
}

/// Narrow provider-neutral JSON generation boundary.
pub trait LlmProvider: Send + Sync {
    /// Returns the stable adapter and model identity for attempt records.
    fn identity(&self) -> ProviderIdentity;

    /// Generates one raw JSON response.
    fn generate_json(
        &self,
        request: GenerationRequest,
    ) -> impl Future<Output = Result<ProviderResponse, ProviderFailure>> + Send;
}

/// Ordered deterministic provider fake used by default tests.
#[derive(Debug, Clone)]
pub struct ScriptedProvider {
    scripts: Arc<Mutex<VecDeque<Result<ProviderResponse, ProviderError>>>>,
    requests: Arc<Mutex<Vec<GenerationRequest>>>,
}

impl ScriptedProvider {
    /// Creates a fake from ordered outcomes.
    #[must_use]
    pub fn new(scripts: impl IntoIterator<Item = Result<ProviderResponse, ProviderError>>) -> Self {
        Self {
            scripts: Arc::new(Mutex::new(scripts.into_iter().collect())),
            requests: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Returns the bounded requests observed so far.
    ///
    /// # Errors
    ///
    /// Returns [`ProviderError::Internal`] when the capture lock was poisoned.
    pub fn requests(&self) -> Result<Vec<GenerationRequest>, ProviderError> {
        let requests = self.requests.lock().map_err(|_| ProviderError::Internal)?;
        Ok(requests.clone())
    }

    /// Returns the observed call count.
    ///
    /// # Errors
    ///
    /// Returns [`ProviderError::Internal`] when the capture lock was poisoned.
    pub fn call_count(&self) -> Result<usize, ProviderError> {
        let requests = self.requests.lock().map_err(|_| ProviderError::Internal)?;
        Ok(requests.len())
    }
}

impl LlmProvider for ScriptedProvider {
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
        let recorded = self
            .requests
            .lock()
            .map(|mut requests| requests.push(request))
            .map_err(|_| ProviderError::Internal);
        let outcome: Result<ProviderResponse, ProviderFailure> = match recorded {
            Ok(()) => self
                .scripts
                .lock()
                .map_err(|_| ProviderError::Internal)
                .and_then(|mut scripts| match scripts.pop_front() {
                    Some(outcome) => outcome,
                    None => Err(ProviderError::Exhausted),
                })
                .map_err(ProviderFailure::from),
            Err(error) => Err(ProviderFailure::unclassified(error)),
        };
        ready(outcome)
    }
}
