use std::time::Duration;

use sqlx::Executor as _;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

const SCHEMA: &str = include_str!("../../../schema.sql");
const SCHEMA_LOCK: i64 = 0x7261_7461_736b_7204;

/// Knowledge persistence failure with no connection details.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PersistenceError {
    /// Database connection failed.
    #[error("the database connection could not be established")]
    Connect(#[source] sqlx::Error),
    /// Current schema application failed.
    #[error("the knowledge schema could not be applied")]
    Schema(#[source] sqlx::Error),
    /// A Knowledge-owned query failed.
    #[error("a knowledge database query failed")]
    Query(#[source] sqlx::Error),
    /// Source identity or provenance is inconsistent.
    #[error("a source reference is invalid")]
    InvalidSource,
    /// Analysis identity contains an invalid bounded version.
    #[error("an analysis identity is invalid")]
    InvalidAnalysisIdentity,
    /// The run has no provider call left, or its calls kept ending without an outcome.
    #[error("the provider call budget is exhausted")]
    AttemptBudgetExhausted,
    /// A numeric value cannot fit its database representation.
    #[error("an analysis value exceeds its database representation")]
    ValueOverflow,
    /// A contract value could not be encoded for owned storage.
    #[error("a contract value could not be encoded")]
    Encode(#[source] serde_json::Error),
    /// The user removed the source from the library.
    #[error("the source was removed from the library")]
    SourceRemoved,
    /// A Knowledge-owned blob a row would reference is missing and could not be stored again.
    #[error("the blob a row would reference is not available")]
    Blob(#[source] crate::BlobError),
}

impl PersistenceError {
    /// Whether a query ran longer than its time limit.
    #[must_use]
    pub(crate) fn is_time_limit(&self) -> bool {
        // 57014 is `query_canceled`: the time limit of a statement.
        matches!(self, Self::Query(sqlx::Error::Database(error))
            if error.code().as_deref() == Some("57014"))
    }

    /// Whether the same input can never be stored, however often it is retried.
    ///
    /// An identity, source reference, number or value the schema cannot represent is a property of
    /// the input, and so is a run that has spent its provider-call budget. A connection, query or
    /// schema failure is the database and may recover.
    #[must_use]
    pub const fn is_permanent(&self) -> bool {
        match self {
            Self::InvalidSource
            | Self::InvalidAnalysisIdentity
            | Self::AttemptBudgetExhausted
            | Self::ValueOverflow
            | Self::SourceRemoved
            | Self::Encode(_) => true,
            Self::Blob(error) => error.is_permanent(),
            Self::Connect(_) | Self::Schema(_) | Self::Query(_) => false,
        }
    }
}

/// One finite database pool owned by Knowledge.
#[derive(Debug, Clone)]
pub struct Database {
    pool: PgPool,
}

impl Database {
    /// Connects the finite pool.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError::Connect`] when the database is unavailable.
    pub async fn connect(
        url: &str,
        max_connections: u32,
        acquire_timeout: Duration,
    ) -> Result<Self, PersistenceError> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(acquire_timeout)
            .connect(url)
            .await
            .map_err(PersistenceError::Connect)?;
        Ok(Self { pool })
    }

    /// Applies the current editable schema definition.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError::Schema`] when the database refuses the schema.
    pub async fn apply_schema(&self) -> Result<(), PersistenceError> {
        let mut transaction = self.pool.begin().await.map_err(PersistenceError::Schema)?;
        sqlx::query("select pg_advisory_xact_lock($1)")
            .bind(SCHEMA_LOCK)
            .execute(&mut *transaction)
            .await
            .map_err(PersistenceError::Schema)?;
        transaction
            .execute(SCHEMA)
            .await
            .map_err(PersistenceError::Schema)?;
        transaction.commit().await.map_err(PersistenceError::Schema)
    }

    /// Returns the owned pool for Knowledge queries.
    #[must_use]
    pub const fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Closes the finite pool.
    pub async fn close(&self) {
        self.pool.close().await;
    }

    #[cfg(feature = "test-support")]
    pub(crate) const fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }
}
