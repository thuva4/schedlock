//! PostgreSQL 14+ backend. Run [`PostgresStore::migrate`] before starting replicas.
use async_trait::async_trait;
use schedlock_core::*;
use sqlx::{PgConnection, PgPool, types::Json};
use std::time::Duration;

pub use sqlx;

/// Raw schema for deployments that manage their own migrations.
pub const SCHEMA: &str = include_str!("../migrations/0001_triggers.sql");

#[derive(Clone)]
pub struct PostgresStore {
    pool: PgPool,
}

impl PostgresStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// # Errors
    /// Returns a store error if the connection cannot be established.
    pub async fn connect(url: &str) -> Result<Self> {
        Ok(Self::new(
            PgPool::connect(url).await.map_err(SchedError::store)?,
        ))
    }

    /// # Errors
    /// Returns a store error if migration or schema verification fails.
    pub async fn migrate(&self) -> Result<()> {
        sqlx::migrate!()
            .run(&self.pool)
            .await
            .map_err(SchedError::store)
    }
}

#[derive(sqlx::FromRow)]
struct Row {
    id: String,
    definition: Json<Trigger>,
    state: String,
    scheduled_at: Timestamp,
    available_at: Timestamp,
    resume_at: Option<Timestamp>,
    lease_id: Option<String>,
    locked_until: Option<Timestamp>,
    retries: i32,
    last_error: Option<String>,
}

impl TryFrom<Row> for Record {
    type Error = SchedError;

    fn try_from(row: Row) -> Result<Self> {
        if row.definition.id.to_string() != row.id {
            return Err(SchedError::Invalid("trigger ID mismatch"));
        }
        Ok(Self {
            trigger: row.definition.0,
            state: row.state.parse()?,
            scheduled_at: row.scheduled_at,
            available_at: row.available_at,
            resume_at: row.resume_at,
            lease_id: row
                .lease_id
                .map(|s| Uuid::parse_str(&s))
                .transpose()
                .map_err(SchedError::store)?,
            locked_until: row.locked_until,
            retries: row.retries.try_into().map_err(SchedError::store)?,
            last_error: row.last_error,
        })
    }
}

async fn now(conn: &mut PgConnection) -> Result<Timestamp> {
    sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(conn)
        .await
        .map_err(SchedError::store)
}

// The caller holds the row lock until commit, including during token validation.
async fn write_locked(conn: &mut PgConnection, row: &Record) -> Result<()> {
    let _: String = sqlx::query_scalar(
        "UPDATE schedlock_triggers SET
        state = $1, scheduled_at = $2, available_at = $3, resume_at = $4,
        lease_id = $5, locked_until = $6, retries = $7, last_error = $8
        WHERE id = $9 RETURNING id",
    )
    .bind(row.state.as_str())
    .bind(row.scheduled_at)
    .bind(row.available_at)
    .bind(row.resume_at)
    .bind(row.lease_id.map(|id| id.to_string()))
    .bind(row.locked_until)
    .bind(row.retries as i32)
    .bind(&row.last_error)
    .bind(row.trigger.id.to_string())
    .fetch_one(conn)
    .await
    .map_err(SchedError::store)?;
    Ok(())
}

#[async_trait]
impl JobStore for PostgresStore {
    async fn insert(&self, trigger: Trigger) -> Result<()> {
        let row = Record::pending(trigger)?;
        sqlx::query(
            "INSERT INTO schedlock_triggers
            (id, definition, state, scheduled_at, available_at) VALUES ($1, $2, 'Pending', $3, $4)",
        )
        .bind(row.trigger.id.to_string())
        .bind(Json(&row.trigger))
        .bind(row.scheduled_at)
        .bind(row.available_at)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            if e.as_database_error()
                .is_some_and(|e| e.is_unique_violation())
            {
                SchedError::Duplicate
            } else {
                SchedError::store(e)
            }
        })?;
        Ok(())
    }

    async fn get(&self, id: Uuid) -> Result<Option<Record>> {
        sqlx::query_as::<_, Row>("SELECT * FROM schedlock_triggers WHERE id = $1")
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(SchedError::store)?
            .map(Record::try_from)
            .transpose()
    }

    async fn claim_due_triggers(&self, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        let at = now(&mut tx).await?;
        let rows = sqlx::query_as::<_, Row>(
            "SELECT * FROM schedlock_triggers
            WHERE (state IN ('Pending', 'Failed') AND available_at <= $1)
               OR (state = 'Running' AND locked_until <= $2)
            ORDER BY COALESCE(locked_until, available_at), id
            LIMIT $3 FOR UPDATE SKIP LOCKED",
        )
        .bind(at)
        .bind(at)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(SchedError::store)?;
        let mut claims = Vec::with_capacity(rows.len());
        for row in rows {
            let mut record = Record::try_from(row)?;
            if let Some(claim) = record.claim(at, ttl)? {
                claims.push(claim);
            }
            write_locked(&mut tx, &record).await?;
        }
        tx.commit().await.map_err(SchedError::store)?;
        Ok(claims)
    }

    async fn update(&self, lease: Lease, update: Update) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        let row =
            sqlx::query_as::<_, Row>("SELECT * FROM schedlock_triggers WHERE id = $1 FOR UPDATE")
                .bind(lease.id.to_string())
                .fetch_optional(&mut *tx)
                .await
                .map_err(SchedError::store)?
                .ok_or(SchedError::LeaseLost)?;
        let mut record = Record::try_from(row)?;
        record.apply(lease, now(&mut tx).await?, update)?;
        write_locked(&mut tx, &record).await?;
        tx.commit().await.map_err(SchedError::store)
    }
}
