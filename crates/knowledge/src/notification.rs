//! The notifications that Knowledge raises for a user (`platform.notification.raised.v1`).
//!
//! Each one is a row of the outbox with an identity derived from what it is about, so the same news
//! is raised once, however often the work behind it is repeated.

use ratatoskr_identifiers::{EntityRef, TenantRef};
use ratatoskr_notification_contracts::{
    NOTIFICATION_CLASS_REGISTRY_VERSION, NotificationClass, NotificationRaised,
};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::budget::{BudgetCeiling, BudgetMeasure, BudgetPurpose, BudgetWindow};
use crate::event_outbox::derived_id;
use crate::{Database, EventOutbox, EventOutboxError, OutboxFact, OutboxSubject, PersistenceError};

/// What one notification says.
struct News {
    class: NotificationClass,
    title: &'static str,
    message: Option<String>,
    operation: Option<EntityRef>,
    analysis: Option<EntityRef>,
    /// Natural identity: a second notification with the same key is dropped.
    key: String,
}

impl News {
    fn fact(self, tenant: TenantRef) -> Result<OutboxFact, EventOutboxError> {
        let notification_id = derived_id(&format!("notification:{}", self.key));
        let aggregate_id = EntityRef::parse(&format!("notification:{notification_id}"))
            .map_err(|_| EventOutboxError::InvalidFact)?;
        let mut payload = serde_json::json!({
            "notification_id": notification_id,
            "class_registry_version": NOTIFICATION_CLASS_REGISTRY_VERSION,
            "class": self.class,
            "recipient": tenant,
            "title": self.title,
        });
        if let Some(object) = payload.as_object_mut() {
            for (name, value) in [
                ("message", self.message.map(serde_json::Value::from)),
                (
                    "operation_ref",
                    self.operation
                        .as_ref()
                        .map(|value| serde_json::json!(value)),
                ),
                (
                    "analysis_ref",
                    self.analysis.map(|value| serde_json::json!(value)),
                ),
            ] {
                if let Some(value) = value {
                    object.insert(name.to_owned(), value);
                }
            }
        }
        let raised: NotificationRaised =
            serde_json::from_value(payload).map_err(|_| EventOutboxError::InvalidFact)?;
        Ok(OutboxFact {
            subject: OutboxSubject::NotificationRaised,
            tenant,
            correlation_id: self.operation.unwrap_or_else(|| aggregate_id.clone()),
            aggregate_id,
            causation_id: None,
            payload: serde_json::to_value(&raised).map_err(|_| EventOutboxError::InvalidFact)?,
            dedupe_key: self.key,
        })
    }
}

/// Tells the user that an analysis which was deferred for `operation` is ready.
pub(crate) async fn raise_analysis_ready(
    transaction: &mut Transaction<'_, Postgres>,
    tenant: TenantRef,
    operation: EntityRef,
    output_id: Uuid,
) -> Result<(), EventOutboxError> {
    let fact = News {
        class: NotificationClass::AnalysisReady,
        title: "Your analysis is ready",
        message: None,
        operation: Some(operation),
        analysis: Some(
            EntityRef::parse(&format!("analysis:{output_id}"))
                .map_err(|_| EventOutboxError::InvalidFact)?,
        ),
        key: format!("analysis_ready:{tenant}:{output_id}"),
    }
    .fact(tenant)?;
    EventOutbox::enqueue_in(transaction, &fact).await?;
    Ok(())
}

/// Tells the tenant whose call was refused that `ceiling` is reached, once in each of its windows.
///
/// A notification must not change how the refused work ends, so a failure here is only logged. The
/// next refused call of the tenant raises the notification then.
pub(crate) async fn raise_budget_reached(
    database: &Database,
    tenant_ref: &str,
    ceiling: BudgetCeiling,
) {
    if let Err(error) = try_raise_budget_reached(database, tenant_ref, ceiling).await {
        tracing::warn!(
            operation = "budget_notification",
            outcome = "not_queued",
            permanent = error.is_permanent(),
            "a budget notification could not be queued"
        );
    }
}

async fn try_raise_budget_reached(
    database: &Database,
    tenant_ref: &str,
    ceiling: BudgetCeiling,
) -> Result<(), EventOutboxError> {
    let tenant: TenantRef = tenant_ref
        .parse()
        .map_err(|_| EventOutboxError::InvalidFact)?;
    let (unit, period, next) = match ceiling.window {
        BudgetWindow::Daily => ("day", "daily", "day"),
        BudgetWindow::Monthly => ("month", "monthly", "month"),
    };
    let purpose = ceiling.purpose.as_str();
    let (work, effect) = match ceiling.purpose {
        BudgetPurpose::Inference | BudgetPurpose::Question => {
            ("AI analysis", "New analyses wait until")
        }
        BudgetPurpose::Archive => (
            "AI analysis of archives",
            "Imported and synchronized items wait until",
        ),
        BudgetPurpose::Embeddings => (
            "search indexing",
            "New items are found only by their words until",
        ),
    };
    let measure = match ceiling.measure {
        BudgetMeasure::Tokens => "token",
        BudgetMeasure::Cost => "cost",
    };
    let outbox = EventOutbox::new(database);
    let mut transaction = outbox.begin().await?;
    // The clock and the time zone of the ledger, so the window here is the window that refused.
    let window: Option<String> = sqlx::query_scalar(
        "insert into knowledge.budget_notices as n
             (tenant_ref, purpose, measure, budget_window, window_start)
         values ($1, $2, $3, $4, date_trunc($5, now()))
         on conflict (tenant_ref, purpose, measure, budget_window) do update
             set window_start = excluded.window_start
             where n.window_start <> excluded.window_start
         returning to_char(window_start, 'YYYY-MM-DD')",
    )
    .bind(tenant_ref)
    .bind(purpose)
    .bind(measure)
    .bind(period)
    .bind(unit)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(PersistenceError::Query)?;
    let Some(window) = window else {
        return Ok(());
    };
    let fact = News {
        class: NotificationClass::BudgetReached,
        title: "AI budget reached",
        message: Some(format!(
            "The {period} {measure} limit for {work} is reached. {effect} the next {next} (UTC)."
        )),
        operation: None,
        analysis: None,
        key: format!("budget_reached:{tenant}:{purpose}:{measure}:{period}:{window}"),
    }
    .fact(tenant)?;
    EventOutbox::enqueue_in(&mut transaction, &fact).await?;
    outbox.commit(transaction).await
}
