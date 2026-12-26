//! What the paid models cost: the use of each spend limit, and the ledger by day.
//!
//! The ledger names no tenant, so every number is one of the whole installation.

use ratatoskr_identifiers::WireTimestamp;
use serde::Serialize;
use sqlx::PgConnection;

use crate::openrouter::OPENROUTER;
use crate::stored_time::wire_time;
use crate::{
    AnalysisWork, BudgetLimits, BudgetPurpose, ChannelRecapProviderMode, Config, Database,
    DeferReason, IndexingIdentity, IngestProviderMode, PersistenceError, ProviderIdentity,
    count_pending_indexing,
};

/// The most days that one report covers.
pub const MODEL_USAGE_MAX_DAYS: u16 = 92;

/// A spend limit of the installation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SpendLimitName {
    /// The analysis of new work.
    NewWork,
    /// The analysis of archive work.
    ArchiveWork,
    /// The vectors of the semantic search.
    Embeddings,
}

/// The use of one limit inside one UTC window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LimitWindow {
    /// The end of the window, when its use starts at zero again.
    pub ends_at: WireTimestamp,
    /// Recorded input plus output tokens.
    pub used_tokens: u64,
    /// The token ceiling.
    pub allowed_tokens: u64,
    /// Estimated cost.
    pub used_cost_micro_usd: u64,
    /// The cost ceiling.
    pub allowed_cost_micro_usd: u64,
}

/// One limit that a configured paid provider can spend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LimitUsage {
    /// Which limit it is.
    pub limit: SpendLimitName,
    /// The purposes of the ledger that the limit pays for.
    pub purposes: Vec<&'static str>,
    /// The configured provider. The ceilings count its calls only.
    pub provider: String,
    /// The configured model.
    pub model: String,
    /// What waits: deliveries that a budget refused, or sources that have no vectors yet.
    pub waiting: u64,
    /// The current UTC day.
    pub day: LimitWindow,
    /// The current UTC month.
    pub month: LimitWindow,
}

/// The calls of one UTC day with the same purpose and model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DailyUsage {
    /// The UTC day, as `YYYY-MM-DD`.
    pub date: String,
    /// The purpose of the ledger.
    pub purpose: String,
    /// The provider that was called.
    pub provider: String,
    /// The model that was called.
    pub model: String,
    /// How many calls the ledger holds.
    pub calls: u64,
    /// Input tokens.
    pub input_tokens: u64,
    /// Output tokens.
    pub output_tokens: u64,
    /// Estimated cost.
    pub cost_micro_usd: u64,
}

/// The report of the whole installation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelUsageReport {
    /// When the numbers were read.
    pub read_at: WireTimestamp,
    /// The limits that a configured paid provider can spend, or nothing without one.
    pub limits: Vec<LimitUsage>,
    /// The first UTC day of `days`.
    pub from: String,
    /// The last UTC day of `days`, which is the current one.
    pub to: String,
    /// The UTC day of the oldest call in the ledger, or nothing when it is empty.
    pub recorded_since: Option<String>,
    /// The calls by day, purpose, provider and model. A day without a call has no entry.
    pub days: Vec<DailyUsage>,
}

/// A limit with the provider that spends it.
#[derive(Debug, Clone)]
struct ConfiguredLimit {
    name: SpendLimitName,
    /// The purposes that the ceilings add up.
    purposes: &'static [BudgetPurpose],
    identity: ProviderIdentity,
    ceilings: BudgetLimits,
    waits: Waits,
}

/// Where the work of a limit waits.
#[derive(Debug, Clone)]
enum Waits {
    /// Among the deliveries that a budget refused, for one kind of work.
    Deliveries(AnalysisWork),
    /// Among the sources that the indexer has still to embed.
    Sources {
        identity: IndexingIdentity,
        max_failure_attempts: i32,
    },
}

/// Reads the report of one configuration.
#[derive(Debug, Clone)]
pub struct ModelUsage {
    database: Database,
    limits: Vec<ConfiguredLimit>,
}

impl ModelUsage {
    /// The report over `database` for the providers and the limits of `config`.
    ///
    /// A limit that no enabled worker can spend is left out: a fixture or a missing provider costs
    /// nothing, and a zero would look like paid work that was free.
    #[must_use]
    pub fn new(database: Database, config: &Config) -> Self {
        let recap = config.channel_recap.enabled
            && config.channel_recap.provider_mode == ChannelRecapProviderMode::OpenRouter;
        let ingest =
            config.ingest.enabled && config.ingest.provider_mode == IngestProviderMode::OpenRouter;
        let mut limits = Vec::new();
        if let Some(provider) = &config.provider.openrouter {
            let mut analysis = |name, purposes, ceilings, work| {
                limits.push(ConfiguredLimit {
                    name,
                    purposes,
                    identity: ProviderIdentity {
                        provider: OPENROUTER.to_owned(),
                        model: provider.model.clone(),
                    },
                    ceilings,
                    waits: Waits::Deliveries(work),
                });
            };
            if ingest || recap {
                analysis(
                    SpendLimitName::NewWork,
                    &[BudgetPurpose::Inference],
                    config.limits.new_work_budget(),
                    AnalysisWork::New,
                );
            }
            if ingest {
                analysis(
                    SpendLimitName::ArchiveWork,
                    &[BudgetPurpose::Archive],
                    config.limits.archive_budget(),
                    AnalysisWork::Archive,
                );
            }
        }
        if let Some(provider) = &config.provider.embeddings {
            let identity = IndexingIdentity {
                provider: provider.backend.as_str().to_owned(),
                model: provider.model.clone(),
                prompt_version: provider.prompt_version.clone(),
            };
            limits.push(ConfiguredLimit {
                name: SpendLimitName::Embeddings,
                purposes: &[BudgetPurpose::Embeddings],
                identity: ProviderIdentity {
                    provider: identity.provider.clone(),
                    model: identity.model.clone(),
                },
                ceilings: config.limits.embeddings_budget(),
                waits: Waits::Sources {
                    identity,
                    max_failure_attempts: i32::try_from(
                        config.limits.embeddings_max_failure_attempts,
                    )
                    .unwrap_or(i32::MAX),
                },
            });
        }
        Self { database, limits }
    }

    /// Reads the use of the limits, and the ledger of the last `days` UTC days with the current one.
    ///
    /// One snapshot answers all of it, so the last day and the use of the day agree.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] when the ledger cannot be read.
    pub async fn read(&self, days: u16) -> Result<ModelUsageReport, PersistenceError> {
        let mut snapshot = self
            .database
            .pool()
            .begin_with("begin isolation level repeatable read read only")
            .await
            .map_err(PersistenceError::Query)?;
        let clock = Clock::read(&mut snapshot, days).await?;
        let mut limits = Vec::with_capacity(self.limits.len());
        for limit in &self.limits {
            limits.push(limit.usage(&mut snapshot, &clock).await?);
        }
        let days = daily_usage(&mut snapshot, days).await?;
        snapshot.commit().await.map_err(PersistenceError::Query)?;
        Ok(ModelUsageReport {
            read_at: clock.now,
            limits,
            from: clock.from,
            to: clock.to,
            recorded_since: clock.recorded_since,
            days,
        })
    }
}

/// The instants of one report, all from the clock of the database that the ceilings use.
struct Clock {
    now: WireTimestamp,
    day_ends: WireTimestamp,
    month_ends: WireTimestamp,
    from: String,
    to: String,
    recorded_since: Option<String>,
}

impl Clock {
    async fn read(connection: &mut PgConnection, days: u16) -> Result<Self, PersistenceError> {
        type Row = (i64, i64, i64, String, String, Option<String>);
        let (now, day_ends, month_ends, from, to, recorded_since): Row = sqlx::query_as(
            "select (extract(epoch from now()) * 1000000)::bigint,
                    (extract(epoch from date_trunc('day', now()) + interval '1 day')
                        * 1000000)::bigint,
                    (extract(epoch from date_trunc('month', now()) + interval '1 month')
                        * 1000000)::bigint,
                    to_char(now() - make_interval(days => $1 - 1), 'YYYY-MM-DD'),
                    to_char(now(), 'YYYY-MM-DD'),
                    (select to_char(min(recorded_at), 'YYYY-MM-DD')
                     from knowledge.provider_usage)",
        )
        .bind(i32::from(days))
        .fetch_one(connection)
        .await
        .map_err(PersistenceError::Query)?;
        let instant = |micros| wire_time(micros).ok_or(PersistenceError::ValueOverflow);
        Ok(Self {
            now: instant(now)?,
            day_ends: instant(day_ends)?,
            month_ends: instant(month_ends)?,
            from,
            to,
            recorded_since,
        })
    }
}

impl ConfiguredLimit {
    async fn usage(
        &self,
        connection: &mut PgConnection,
        clock: &Clock,
    ) -> Result<LimitUsage, PersistenceError> {
        let purposes: Vec<&'static str> = self
            .purposes
            .iter()
            .map(|purpose| purpose.as_str())
            .collect();
        let (day_tokens, day_cost, month_tokens, month_cost): (i64, i64, i64, i64) =
            sqlx::query_as(
                "select coalesce(sum(input_tokens + output_tokens)
                            filter (where recorded_at >= date_trunc('day', now())), 0)::bigint,
                        coalesce(sum(estimated_cost_micro_usd)
                            filter (where recorded_at >= date_trunc('day', now())), 0)::bigint,
                        coalesce(sum(input_tokens + output_tokens), 0)::bigint,
                        coalesce(sum(estimated_cost_micro_usd), 0)::bigint
                 from knowledge.provider_usage
                 where provider = $1 and purpose = any($2)
                   and recorded_at >= date_trunc('month', now())",
            )
            .bind(&self.identity.provider)
            .bind(&purposes)
            .fetch_one(&mut *connection)
            .await
            .map_err(PersistenceError::Query)?;
        Ok(LimitUsage {
            limit: self.name,
            purposes,
            provider: self.identity.provider.clone(),
            model: self.identity.model.clone(),
            waiting: unsigned(self.waits.count(connection).await?)?,
            day: LimitWindow {
                ends_at: clock.day_ends,
                used_tokens: unsigned(day_tokens)?,
                allowed_tokens: self.ceilings.daily_tokens,
                used_cost_micro_usd: unsigned(day_cost)?,
                allowed_cost_micro_usd: self.ceilings.daily_cost_micro_usd,
            },
            month: LimitWindow {
                ends_at: clock.month_ends,
                used_tokens: unsigned(month_tokens)?,
                allowed_tokens: self.ceilings.monthly_tokens,
                used_cost_micro_usd: unsigned(month_cost)?,
                allowed_cost_micro_usd: self.ceilings.monthly_cost_micro_usd,
            },
        })
    }
}

impl Waits {
    async fn count(&self, connection: &mut PgConnection) -> Result<i64, PersistenceError> {
        match self {
            Self::Deliveries(work) => sqlx::query_scalar(
                "select count(*) from knowledge.deferred_deliveries
                 where reason = $1 and work = $2",
            )
            .bind(DeferReason::Budget.as_str())
            .bind(work.as_str())
            .fetch_one(connection)
            .await
            .map_err(PersistenceError::Query),
            Self::Sources {
                identity,
                max_failure_attempts,
            } => count_pending_indexing(connection, identity, *max_failure_attempts).await,
        }
    }
}

async fn daily_usage(
    connection: &mut PgConnection,
    days: u16,
) -> Result<Vec<DailyUsage>, PersistenceError> {
    type Row = (String, String, String, String, i64, i64, i64, i64);
    let rows: Vec<Row> = sqlx::query_as(
        "select to_char(day, 'YYYY-MM-DD'), purpose, provider, model,
                calls, input_tokens, output_tokens, cost
         from (select date_trunc('day', recorded_at) as day, purpose, provider, model,
                      count(*) as calls,
                      sum(input_tokens)::bigint as input_tokens,
                      sum(output_tokens)::bigint as output_tokens,
                      sum(estimated_cost_micro_usd)::bigint as cost
               from knowledge.provider_usage
               where recorded_at >= date_trunc('day', now()) - make_interval(days => $1 - 1)
               group by 1, 2, 3, 4) grouped
         order by day, purpose, provider, model",
    )
    .bind(i32::from(days))
    .fetch_all(connection)
    .await
    .map_err(PersistenceError::Query)?;
    rows.into_iter()
        .map(
            |(date, purpose, provider, model, calls, input_tokens, output_tokens, cost)| {
                Ok(DailyUsage {
                    date,
                    purpose,
                    provider,
                    model,
                    calls: unsigned(calls)?,
                    input_tokens: unsigned(input_tokens)?,
                    output_tokens: unsigned(output_tokens)?,
                    cost_micro_usd: unsigned(cost)?,
                })
            },
        )
        .collect()
}

fn unsigned(value: i64) -> Result<u64, PersistenceError> {
    u64::try_from(value).map_err(|_| PersistenceError::ValueOverflow)
}

impl crate::Limits {
    /// The ceilings of the analysis of new work.
    #[must_use]
    pub const fn new_work_budget(&self) -> BudgetLimits {
        BudgetLimits {
            daily_tokens: self.provider_daily_token_budget,
            monthly_tokens: self.provider_monthly_token_budget,
            daily_cost_micro_usd: self.provider_daily_cost_micro_usd,
            monthly_cost_micro_usd: self.provider_monthly_cost_micro_usd,
        }
    }

    /// The ceilings of the analysis of archive work.
    #[must_use]
    pub const fn archive_budget(&self) -> BudgetLimits {
        BudgetLimits {
            daily_tokens: self.archive_daily_token_budget,
            monthly_tokens: self.archive_monthly_token_budget,
            daily_cost_micro_usd: self.archive_daily_cost_micro_usd,
            monthly_cost_micro_usd: self.archive_monthly_cost_micro_usd,
        }
    }

    /// The ceilings of the embeddings.
    #[must_use]
    pub const fn embeddings_budget(&self) -> BudgetLimits {
        BudgetLimits {
            daily_tokens: self.embeddings_daily_token_budget,
            monthly_tokens: self.embeddings_monthly_token_budget,
            daily_cost_micro_usd: self.embeddings_daily_cost_micro_usd,
            monthly_cost_micro_usd: self.embeddings_monthly_cost_micro_usd,
        }
    }
}
