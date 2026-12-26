//! Composition wrapper ordering rate, budget, execution, and usage recording.

use std::sync::Arc;

use crate::{
    AnalysisWork, BudgetError, BudgetLedger, BudgetLimits, GenerationRequest, LlmProvider,
    ProviderError, ProviderFailure, ProviderFailureClass, ProviderIdentity, ProviderUsage,
    RateLimiter, TokenPrices,
};

/// Conservative projection inputs applied before every inner call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpendControls {
    /// Daily and monthly token and cost ceilings of the new work.
    pub limits: BudgetLimits,
    /// The ceilings of the archive work, which it does not share with the new work.
    pub archive_limits: BudgetLimits,
    /// Per-token price configuration for cost estimation.
    pub prices: TokenPrices,
    /// Configured output bound used as the projected output tokens.
    pub max_output_tokens: u32,
}

/// Wraps any provider with the shared rate limiter and durable budget ledger.
///
/// New work and archive work have separate ceilings, and a question is new work. Admission is spaced by the
/// limiter; spend is refused before the call using a conservative projection,
/// which is recorded before the request starts and corrected after it. A call
/// that is refused takes no turn of the limiter. A failed correction never
/// discards a valid response; it is logged with bounded fields only.
#[derive(Debug)]
pub struct ControlledProvider<P> {
    inner: P,
    limiter: Arc<RateLimiter>,
    ledger: BudgetLedger,
    question_ledger: BudgetLedger,
    archive_ledger: BudgetLedger,
    controls: SpendControls,
}

/// Supplied-context characters per estimated input token.
const CHARACTERS_PER_TOKEN: usize = 4;

impl<P> ControlledProvider<P> {
    /// Composes the controls around one inner provider.
    #[must_use]
    pub fn new(
        inner: P,
        limiter: Arc<RateLimiter>,
        ledger: BudgetLedger,
        controls: SpendControls,
    ) -> Self {
        Self {
            inner,
            limiter,
            question_ledger: ledger.clone().for_questions(),
            archive_ledger: ledger.clone().for_archives(),
            ledger,
            controls,
        }
    }
}

fn projected_input_tokens(request: &GenerationRequest) -> u64 {
    let characters = request
        .system_policy
        .chars()
        .count()
        .saturating_add(request.task_instruction.chars().count())
        .saturating_add(request.source_content.chars().count());
    u64::try_from(characters.div_ceil(CHARACTERS_PER_TOKEN)).unwrap_or(u64::MAX)
}

impl<P: LlmProvider> LlmProvider for ControlledProvider<P> {
    fn identity(&self) -> ProviderIdentity {
        self.inner.identity()
    }

    async fn generate_json(
        &self,
        request: GenerationRequest,
    ) -> Result<crate::ProviderResponse, ProviderFailure> {
        let work = request.work;
        let (ledger, limits) = match work {
            AnalysisWork::New => (&self.ledger, &self.controls.limits),
            AnalysisWork::Question => (&self.question_ledger, &self.controls.limits),
            AnalysisWork::Archive => (&self.archive_ledger, &self.controls.archive_limits),
        };
        let prices = &self.controls.prices;
        let identity = self.inner.identity();
        let projected = ProviderUsage {
            input_tokens: projected_input_tokens(&request),
            output_tokens: u64::from(self.controls.max_output_tokens),
        };
        // All work shares the limiter, so a refused import must not take the turns of new work. The
        // projection is recorded only after the wait: a call that is cancelled in it was not sent.
        let affordable = ledger
            .ensure_within_budget(
                &identity.provider,
                projected.input_tokens,
                projected.output_tokens,
                prices,
                limits,
            )
            .await;
        let admitted = match affordable {
            Ok(()) => {
                self.limiter.admit().await;
                ledger
                    .admit(
                        &identity.provider,
                        &identity.model,
                        projected,
                        prices,
                        limits,
                    )
                    .await
            }
            Err(error) => Err(error),
        };
        let usage_id = match admitted {
            Ok(usage_id) => usage_id,
            Err(error) => {
                let failure = budget_failure(&error);
                tracing::info!(
                    operation = "provider_call",
                    provider = %identity.provider,
                    model = %identity.model,
                    outcome = "refused",
                    work = work.as_str(),
                    failure_class = failure.class.as_str()
                );
                if let BudgetError::NeverFits(ceiling) = &error {
                    tracing::warn!(
                        work = work.as_str(),
                        window = ?ceiling.window,
                        measure = ?ceiling.measure,
                        "one call is larger than a whole spend limit; it waits for a higher limit"
                    );
                }
                return Err(failure);
            }
        };
        let started = std::time::Instant::now();
        let outcome = self.inner.generate_json(request).await;
        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        match &outcome {
            Ok(response) => tracing::info!(
                operation = "provider_call",
                provider = %identity.provider,
                model = %identity.model,
                outcome = "accepted",
                input_tokens = response.usage.input_tokens,
                output_tokens = response.usage.output_tokens,
                duration_ms
            ),
            Err(failure) => tracing::info!(
                operation = "provider_call",
                provider = %identity.provider,
                model = %identity.model,
                outcome = "failed",
                failure_class = failure.class.as_str(),
                http_status = failure.http_status,
                input_tokens = failure.usage.map(|usage| usage.input_tokens),
                output_tokens = failure.usage.map(|usage| usage.output_tokens),
                duration_ms
            ),
        }
        let used = outcome.as_ref().map(|response| response.usage);
        if ledger.settle(usage_id, used, prices).await.is_err() {
            tracing::warn!(
                operation = "provider_call",
                outcome = "usage_record_failed",
                provider = %identity.provider,
                model = %identity.model
            );
        }
        outcome
    }
}

fn budget_failure(error: &BudgetError) -> ProviderFailure {
    match error {
        BudgetError::Exhausted(ceiling) => ProviderFailure {
            error: ProviderError::BudgetExhausted,
            class: ProviderFailureClass::BudgetExhausted,
            http_status: None,
            ceiling: Some(*ceiling),
            usage: None,
        },
        // The ceiling is not reached, so no owner is told that it is.
        BudgetError::NeverFits(_) => ProviderFailure {
            error: ProviderError::AboveCeiling,
            class: ProviderFailureClass::BudgetExhausted,
            http_status: None,
            ceiling: None,
            usage: None,
        },
        // The ledger shares the analysis database; treat unavailability as a
        // retryable transport condition rather than losing the run.
        BudgetError::Query(_) => ProviderFailure {
            error: ProviderError::Transient,
            class: ProviderFailureClass::Unclassified,
            http_status: None,
            ceiling: None,
            usage: None,
        },
        BudgetError::Overflow => ProviderFailure {
            error: ProviderError::Permanent,
            class: ProviderFailureClass::Unclassified,
            http_status: None,
            ceiling: None,
            usage: None,
        },
    }
}
