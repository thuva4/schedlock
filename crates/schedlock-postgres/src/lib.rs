//! PostgreSQL 14+ backend. Run [`PostgresStore::migrate`] before starting replicas.
use async_trait::async_trait;
use schedlock_core::*;
use sqlx::{FromRow, Row as _};
use sqlx::{PgConnection, PgPool, types::Json};
use std::time::Duration;

pub use sqlx;

/// Raw schema for deployments that manage their own migrations.
pub const SCHEMA: &str = concat!(
    include_str!("../migrations/0001_triggers.sql"),
    "\n",
    include_str!("../migrations/0002_operations.sql")
);

#[derive(Clone)]
pub struct PostgresStore {
    jitter: Jitter,
    pool: PgPool,
}

impl PostgresStore {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            jitter: Jitter::default(),
        }
    }

    #[must_use]
    pub fn with_retry_jitter(mut self, jitter: Jitter) -> Self {
        self.jitter = jitter;
        self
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
        validate_claim(at, ttl)?;
        let rows = sqlx::query(
            "SELECT * FROM schedlock_triggers
            WHERE control = 'Active' AND ((state IN ('Pending', 'Failed') AND available_at <= $1)
               OR (state = 'Running' AND locked_until <= $2))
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
        for raw in rows {
            // Decode per row so one invalid definition cannot block the whole queue.
            let id: String = raw.try_get("id").map_err(SchedError::store)?;
            let decoded = Row::from_row(&raw)
                .map_err(SchedError::store)
                .and_then(Record::try_from)
                .and_then(|mut row| {
                    row.trigger.validate_definition()?;
                    let (claim, event) = row.claim_event(at, ttl)?;
                    Ok((row, claim, event))
                });
            let event = match decoded {
                Ok((row, claim, event)) => {
                    claims.extend(claim);
                    write_locked(&mut tx, &row).await?;
                    event
                }
                Err(_) => {
                    sqlx::query(
                        "UPDATE schedlock_triggers SET state='DeadLetter',
                        lease_id=NULL, locked_until=NULL, last_error='invalid stored trigger'
                        WHERE id = $1",
                    )
                    .bind(&id)
                    .execute(&mut *tx)
                    .await
                    .map_err(SchedError::store)?;
                    Event::new(
                        at,
                        raw.try_get("scheduled_at").map_err(SchedError::store)?,
                        raw.try_get::<i32, _>("retries")
                            .map_err(SchedError::store)? as u32,
                        EventKind::Quarantined,
                    )
                }
            };
            log_event(&mut tx, &id, &event).await?;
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
        if let Some(event) = record.update_event(lease, now(&mut tx).await?, update, self.jitter)? {
            log_event(&mut tx, &lease.id.to_string(), &event).await?;
        }
        write_locked(&mut tx, &record).await?;
        tx.commit().await.map_err(SchedError::store)
    }
}

async fn log_event(conn: &mut PgConnection, id: &str, event: &Event) -> Result<()> {
    sqlx::query(
        "INSERT INTO schedlock_history (trigger_id, recorded_at, detail) VALUES ($1, $2, $3)",
    )
    .bind(id)
    .bind(event.at)
    .bind(Json(event))
    .execute(conn)
    .await
    .map_err(SchedError::store)?;
    Ok(())
}

#[async_trait]
impl AdminStore for PostgresStore {
    async fn administer(&self, id: Uuid, command: Command) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        let key = id.to_string();
        let raw = sqlx::query("SELECT * FROM schedlock_triggers WHERE id = $1 FOR UPDATE")
            .bind(&key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(SchedError::store)?
            .ok_or(SchedError::Invalid("unknown trigger"))?;
        let at = now(&mut tx).await?;
        // Discard must also work for a quarantined, undecodable payload.
        let event = if matches!(command, Command::Discard) {
            if raw
                .try_get::<String, _>("state")
                .map_err(SchedError::store)?
                != "DeadLetter"
            {
                return Err(SchedError::Invalid("expected dead letter"));
            }
            sqlx::query(
                "UPDATE schedlock_triggers SET state='Completed', control='Cancelled',
                    resume_at=NULL WHERE id = $1",
            )
            .bind(&key)
            .execute(&mut *tx)
            .await
            .map_err(SchedError::store)?;
            Event::new(
                at,
                raw.try_get("scheduled_at").map_err(SchedError::store)?,
                raw.try_get::<i32, _>("retries")
                    .map_err(SchedError::store)? as u32,
                EventKind::Discarded,
            )
        } else {
            let mut control: Control = raw
                .try_get::<String, _>("control")
                .map_err(SchedError::store)?
                .parse()?;
            let mut row = Record::try_from(Row::from_row(&raw).map_err(SchedError::store)?)?;
            let event = row.administer(&mut control, command, at)?;
            write_locked(&mut tx, &row).await?;
            sqlx::query(
                "UPDATE schedlock_triggers SET control = $1, definition = $2 WHERE id = $3",
            )
            .bind(control.as_str())
            .bind(Json(&row.trigger))
            .bind(&key)
            .execute(&mut *tx)
            .await
            .map_err(SchedError::store)?;
            event
        };
        log_event(&mut tx, &key, &event).await?;
        tx.commit().await.map_err(SchedError::store)
    }

    async fn list(
        &self,
        state: Option<State>,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Summary>> {
        let filter = state.map(State::as_str);
        let entries = sqlx::query_as::<_, (String, String, String, Timestamp)>(
            "SELECT id, state, control, scheduled_at FROM schedlock_triggers
             WHERE id > $1 AND (state = $2 OR $3) ORDER BY id LIMIT $4",
        )
        .bind(after.map(|id| id.to_string()).unwrap_or_default())
        .bind(filter)
        .bind(filter.is_none())
        .bind(i64::from(limit.min(1000)))
        .fetch_all(&self.pool)
        .await
        .map_err(SchedError::store)?;
        entries
            .into_iter()
            .map(|(id, state, control, scheduled_at)| {
                Ok(Summary {
                    id: id.parse().map_err(SchedError::store)?,
                    state: state.parse()?,
                    control: control.parse()?,
                    scheduled_at,
                })
            })
            .collect()
    }

    async fn history(&self, id: Uuid, after: i64, limit: u32) -> Result<Vec<HistoryEntry>> {
        let entries = sqlx::query_as::<_, (i64, Json<Event>)>(
            "SELECT seq, detail FROM schedlock_history WHERE trigger_id = $1 AND seq > $2 ORDER BY seq LIMIT $3")
            .bind(id.to_string()).bind(after).bind(i64::from(limit.min(1000)))
            .fetch_all(&self.pool).await.map_err(SchedError::store)?;
        Ok(entries
            .into_iter()
            .map(|(sequence, Json(event))| HistoryEntry { sequence, event })
            .collect())
    }

    async fn prune_history(&self, before: Timestamp) -> Result<u64> {
        Ok(sqlx::query("DELETE FROM schedlock_history WHERE seq IN (SELECT seq FROM schedlock_history WHERE recorded_at < $1 ORDER BY recorded_at, seq LIMIT 1000)").bind(before).execute(&self.pool).await.map_err(SchedError::store)?.rows_affected())
    }
}
