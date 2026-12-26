//! Durable token and estimated-cost accounting for real provider calls.

use sqlx::PgPool;
use uuid::Uuid;

use crate::{ProviderFailure, ProviderUsage};

/// Daily and monthly spend ceilings enforced before each provider call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetLimits {
    /// Maximum input plus output tokens per UTC day.
    pub daily_tokens: u64,
    /// Maximum input plus output tokens per UTC month.
    pub monthly_tokens: u64,
    /// Maximum estimated cost in micro-US dollars per UTC day.
    pub daily_cost_micro_usd: u64,
    /// Maximum estimated cost in micro-US dollars per UTC month.
    pub monthly_cost_micro_usd: u64,
}

/// Per-token price configuration in micro-US dollars per million tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokenPrices {
    /// Input-token price in micro-US dollars per million tokens.
    pub input_micro_usd_per_mtoken: u64,
    /// Output-token price in micro-US dollars per million tokens.
    pub output_micro_usd_per_mtoken: u64,
}

/// Ledger accounting window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetWindow {
    /// The current UTC day.
    Daily,
    /// The current UTC month.
    Monthly,
}

/// What a ledger accounts for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetPurpose {
    /// Model calls that analyse new work.
    Inference,
    /// Model calls that answer a question of a user.
    Question,
    /// Model calls that analyse archive work.
    Archive,
    /// Calls that embed text for the semantic search.
    Embeddings,
}

impl BudgetPurpose {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Inference => "inference",
            Self::Question => "question",
            Self::Archive => "archive",
            Self::Embeddings => "embeddings",
        }
    }

    /// The purposes whose calls count against the same ceilings as this one, itself included. The
    /// first one names the limit.
    pub(crate) const fn sharing(self) -> &'static [Self] {
        match self {
            Self::Inference | Self::Question => &[Self::Inference, Self::Question],
            Self::Archive => &[Self::Archive],
            Self::Embeddings => &[Self::Embeddings],
        }
    }

    /// The names of [`Self::sharing`].
    pub(crate) fn sharing_names(self) -> Vec<&'static str> {
        self.sharing()
            .iter()
            .map(|purpose| purpose.as_str())
            .collect()
    }
}

/// What a ceiling limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetMeasure {
    /// Input plus output tokens.
    Tokens,
    /// Estimated cost.
    Cost,
}

/// The ceiling that refused a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetCeiling {
    /// The ledger of the ceiling.
    pub purpose: BudgetPurpose,
    /// The window that the ceiling covers.
    pub window: BudgetWindow,
    /// What the ceiling limits.
    pub measure: BudgetMeasure,
}

/// Budget refusal or ledger failure carrying no request content.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BudgetError {
    /// The projected or recorded spend exceeds a configured ceiling.
    #[error("the configured provider spend ceiling is exhausted")]
    Exhausted(BudgetCeiling),
    /// The projection alone is above a configured ceiling, so no later window can admit the call.
    #[error("the call is larger than a whole provider spend ceiling")]
    NeverFits(BudgetCeiling),
    /// A ledger query failed.
    #[error("a budget ledger query failed")]
    Query(#[source] sqlx::Error),
    /// A token or cost value cannot fit its database representation.
    #[error("a budget value exceeds its database representation")]
    Overflow,
}

impl TokenPrices {
    /// Estimates one call's cost with ceiling rounding; `None` on overflow.
    #[must_use]
    pub fn estimate_cost_micro_usd(&self, input_tokens: u64, output_tokens: u64) -> Option<u64> {
        const MICROS_PER_MTOKEN: u128 = 1_000_000;
        let total = (u128::from(input_tokens))
            .saturating_mul(u128::from(self.input_micro_usd_per_mtoken))
            .saturating_add(
                u128::from(output_tokens)
                    .saturating_mul(u128::from(self.output_micro_usd_per_mtoken)),
            );
        u64::try_from(total.div_ceil(MICROS_PER_MTOKEN)).ok()
    }
}

/// Knowledge-owned durable usage ledger backing the spend ceilings.
///
/// New work, archive work and embeddings have separate ceilings, and one provider can serve them all,
/// so a ledger writes the rows of one purpose and reads the ones that share its ceilings.
#[derive(Debug, Clone)]
pub struct BudgetLedger {
    pool: PgPool,
    purpose: BudgetPurpose,
}

impl BudgetLedger {
    /// Creates the ledger of the new analysis work over the owned database pool.
    #[must_use]
    pub const fn new(pool: PgPool) -> Self {
        Self {
            pool,
            purpose: BudgetPurpose::Inference,
        }
    }

    /// The ledger of the archive analysis work over the same database.
    #[must_use]
    pub fn for_archives(self) -> Self {
        Self {
            purpose: BudgetPurpose::Archive,
            ..self
        }
    }

    /// The ledger of the questions of the users over the same database. It shares the ceilings of the
    /// new analysis work.
    #[must_use]
    pub fn for_questions(self) -> Self {
        Self {
            purpose: BudgetPurpose::Question,
            ..self
        }
    }

    /// The embeddings ledger over the same database.
    #[must_use]
    pub fn for_embeddings(self) -> Self {
        Self {
            purpose: BudgetPurpose::Embeddings,
            ..self
        }
    }

    /// Admits one call and records its projection, before the request starts.
    ///
    /// The row is there while the call runs, so a call that is cancelled or whose process dies stays
    /// counted, and a second call sees the first one. [`Self::settle`] corrects it.
    ///
    /// # Errors
    ///
    /// Returns [`BudgetError::Exhausted`] when the projection would overrun a ceiling,
    /// [`BudgetError::NeverFits`] when it is above a whole ceiling, and [`BudgetError`] for ledger
    /// failures. Nothing is recorded then.
    pub async fn admit(
        &self,
        provider: &str,
        model: &str,
        projected: ProviderUsage,
        prices: &TokenPrices,
        limits: &BudgetLimits,
    ) -> Result<Uuid, BudgetError> {
        self.ensure_within_budget(
            provider,
            projected.input_tokens,
            projected.output_tokens,
            prices,
            limits,
        )
        .await?;
        let cost = prices
            .estimate_cost_micro_usd(projected.input_tokens, projected.output_tokens)
            .ok_or(BudgetError::Overflow)?;
        self.record_usage(provider, model, projected, cost).await
    }

    /// Replaces the projection of an admitted call with its outcome.
    ///
    /// An answer gives the actual usage, and so does a failure whose usage the provider said. Another
    /// failure that the provider can bill keeps the projection.
    /// A failure that it does not bill removes the row. When this fails the projection stays, which
    /// can only make the ledger refuse too early.
    ///
    /// # Errors
    ///
    /// Returns [`BudgetError`] when persistence fails or values overflow.
    pub async fn settle(
        &self,
        usage_id: Uuid,
        outcome: Result<ProviderUsage, &ProviderFailure>,
        prices: &TokenPrices,
    ) -> Result<(), BudgetError> {
        let query = match outcome.or_else(|failure| failure.usage.ok_or(failure)) {
            Err(failure) if failure.may_be_billed() => return Ok(()),
            Err(_) => sqlx::query("delete from knowledge.provider_usage where usage_id = $1")
                .bind(usage_id),
            Ok(usage) => {
                let cost = prices
                    .estimate_cost_micro_usd(usage.input_tokens, usage.output_tokens)
                    .ok_or(BudgetError::Overflow)?;
                sqlx::query(
                    "update knowledge.provider_usage
                     set input_tokens = $2, output_tokens = $3, estimated_cost_micro_usd = $4
                     where usage_id = $1",
                )
                .bind(usage_id)
                .bind(i64::try_from(usage.input_tokens).map_err(|_| BudgetError::Overflow)?)
                .bind(i64::try_from(usage.output_tokens).map_err(|_| BudgetError::Overflow)?)
                .bind(i64::try_from(cost).map_err(|_| BudgetError::Overflow)?)
            }
        };
        query
            .execute(&self.pool)
            .await
            .map_err(BudgetError::Query)?;
        Ok(())
    }

    /// Records one call's usage and estimated cost and returns the identity of the row.
    ///
    /// # Errors
    ///
    /// Returns [`BudgetError`] when persistence fails or values overflow.
    pub async fn record_usage(
        &self,
        provider: &str,
        model: &str,
        usage: ProviderUsage,
        estimated_cost_micro_usd: u64,
    ) -> Result<Uuid, BudgetError> {
        let input_tokens = i64::try_from(usage.input_tokens).map_err(|_| BudgetError::Overflow)?;
        let output_tokens =
            i64::try_from(usage.output_tokens).map_err(|_| BudgetError::Overflow)?;
        let cost = i64::try_from(estimated_cost_micro_usd).map_err(|_| BudgetError::Overflow)?;
        let usage_id = Uuid::now_v7();
        sqlx::query(
            "insert into knowledge.provider_usage (
                usage_id, provider, model, input_tokens, output_tokens,
                estimated_cost_micro_usd, purpose
             ) values ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(usage_id)
        .bind(provider)
        .bind(model)
        .bind(input_tokens)
        .bind(output_tokens)
        .bind(cost)
        .bind(self.purpose.as_str())
        .execute(&self.pool)
        .await
        .map_err(BudgetError::Query)?;
        Ok(usage_id)
    }

    /// Returns `(tokens, cost)` recorded for one provider inside the window, over every purpose
    /// that shares the ceilings.
    ///
    /// # Errors
    ///
    /// Returns [`BudgetError`] when the query fails or totals overflow.
    pub async fn window_totals(
        &self,
        provider: &str,
        window: BudgetWindow,
    ) -> Result<(u64, u64), BudgetError> {
        let (tokens, cost): (i64, i64) = match window {
            BudgetWindow::Daily => {
                sqlx::query_as(
                    "select coalesce(sum(input_tokens + output_tokens), 0)::bigint,
                            coalesce(sum(estimated_cost_micro_usd), 0)::bigint
                     from knowledge.provider_usage
                     where provider = $1 and purpose = any($2) and recorded_at >= date_trunc('day', now())",
                )
                .bind(provider)
                .bind(self.purpose.sharing_names())
                .fetch_one(&self.pool)
                .await
            }
            BudgetWindow::Monthly => {
                sqlx::query_as(
                    "select coalesce(sum(input_tokens + output_tokens), 0)::bigint,
                            coalesce(sum(estimated_cost_micro_usd), 0)::bigint
                     from knowledge.provider_usage
                     where provider = $1 and purpose = any($2) and recorded_at >= date_trunc('month', now())",
                )
                .bind(provider)
                .bind(self.purpose.sharing_names())
                .fetch_one(&self.pool)
                .await
            }
        }
        .map_err(BudgetError::Query)?;
        Ok((
            u64::try_from(tokens).map_err(|_| BudgetError::Overflow)?,
            u64::try_from(cost).map_err(|_| BudgetError::Overflow)?,
        ))
    }

    /// Refuses the call when its conservative projection would exceed either
    /// the token or cost ceiling in any window.
    ///
    /// # Errors
    ///
    /// Returns [`BudgetError::Exhausted`] when the projection would overrun a
    /// ceiling, [`BudgetError::NeverFits`] when it is above a whole ceiling, and
    /// [`BudgetError`] for ledger failures.
    pub async fn ensure_within_budget(
        &self,
        provider: &str,
        projected_input_tokens: u64,
        projected_output_tokens: u64,
        prices: &TokenPrices,
        limits: &BudgetLimits,
    ) -> Result<(), BudgetError> {
        let projected_cost = prices
            .estimate_cost_micro_usd(projected_input_tokens, projected_output_tokens)
            .ok_or(BudgetError::Overflow)?;
        let projected_tokens = projected_input_tokens.saturating_add(projected_output_tokens);
        let (day_tokens, day_cost) = self.window_totals(provider, BudgetWindow::Daily).await?;
        let (month_tokens, month_cost) =
            self.window_totals(provider, BudgetWindow::Monthly).await?;
        // The month comes first: when both windows refuse, the work waits for the longer one.
        let ceilings = [
            (
                month_tokens,
                projected_tokens,
                limits.monthly_tokens,
                BudgetWindow::Monthly,
                BudgetMeasure::Tokens,
            ),
            (
                month_cost,
                projected_cost,
                limits.monthly_cost_micro_usd,
                BudgetWindow::Monthly,
                BudgetMeasure::Cost,
            ),
            (
                day_tokens,
                projected_tokens,
                limits.daily_tokens,
                BudgetWindow::Daily,
                BudgetMeasure::Tokens,
            ),
            (
                day_cost,
                projected_cost,
                limits.daily_cost_micro_usd,
                BudgetWindow::Daily,
                BudgetMeasure::Cost,
            ),
        ];
        let ceiling = |window, measure| BudgetCeiling {
            purpose: self
                .purpose
                .sharing()
                .first()
                .copied()
                .unwrap_or(self.purpose),
            window,
            measure,
        };
        for (_, projected, limit, window, measure) in ceilings {
            if projected > limit {
                return Err(BudgetError::NeverFits(ceiling(window, measure)));
            }
        }
        for (used, projected, limit, window, measure) in ceilings {
            if used.saturating_add(projected) > limit {
                return Err(BudgetError::Exhausted(ceiling(window, measure)));
            }
        }
        Ok(())
    }
}
