//! PostgreSQL 14+ backend. Run [`PostgresStore::migrate`] before starting replicas.
use async_trait::async_trait;
use schedlock_core::*;
use sqlx::{FromRow, Row as _};
use sqlx::{
    PgConnection, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
    types::Json,
};
use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    sync::{Arc, RwLock},
    time::Duration,
};

pub use sqlx;

/// Raw schema for deployments that manage their own migrations.
pub const SCHEMA: &str = concat!(
    include_str!("../migrations/0001_triggers.sql"),
    "\n",
    include_str!("../migrations/0002_operations.sql"),
    "\n",
    include_str!("../migrations/0003_cluster.sql"),
    "\n",
    include_str!("../migrations/0004_retention.sql"),
    "\n",
    include_str!("../migrations/0005_indexes.sql")
);

#[derive(Clone)]
pub struct PostgresStore {
    jitter: Jitter,
    pool: PgPool,
    history: bool,
    queues: Arc<RwLock<HashMap<String, i64>>>,
}

impl PostgresStore {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            jitter: Jitter::default(),
            history: true,
            queues: Arc::new(RwLock::new(HashMap::from([("default".into(), 0)]))),
        }
    }

    #[must_use]
    pub fn with_retry_jitter(mut self, jitter: Jitter) -> Self {
        self.jitter = jitter;
        self
    }

    /// Enable or disable writing operational events to `schedlock_history`.
    #[must_use]
    pub fn with_history(mut self, enabled: bool) -> Self {
        self.history = enabled;
        self
    }

    /// Connect with a 5-second pool acquisition timeout and server-side statement,
    /// lock, and idle-in-transaction timeouts (`30s`, `5s`, `15s`).
    ///
    /// # Errors
    /// Returns a store error if the URL is invalid or the connection cannot be established.
    pub async fn connect(url: &str) -> Result<Self> {
        let options = PgConnectOptions::from_str(url).map_err(SchedError::store)?;
        let pool = PgPoolOptions::new()
            .acquire_timeout(Duration::from_secs(5))
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    sqlx::query(
                        "SELECT set_config('statement_timeout', '30s', false),
                                set_config('lock_timeout', '5s', false),
                                set_config('idle_in_transaction_session_timeout', '15s', false)",
                    )
                    .execute(conn)
                    .await?;
                    Ok(())
                })
            })
            .connect_with(options)
            .await
            .map_err(SchedError::store)?;
        Ok(Self::new(pool))
    }

    /// # Errors
    /// Returns a store error if migration or schema verification fails.
    pub async fn migrate(&self) -> Result<()> {
        sqlx::migrate!()
            .run(&self.pool)
            .await
            .map_err(SchedError::store)
    }
    async fn queue_cap(&self, queue: &str) -> Result<i64> {
        if let Some(&cap) = self.queues.read().unwrap().get(queue) {
            return Ok(cap);
        }
        let declared =
            sqlx::query_scalar::<_, i64>("SELECT max_active FROM schedlock_queues WHERE name=$1")
                .bind(queue)
                .fetch_optional(&self.pool)
                .await
                .map_err(SchedError::store)?
                .ok_or(SchedError::Invalid("unknown queue"))?;
        self.queues
            .write()
            .unwrap()
            .insert(queue.to_owned(), declared);
        Ok(declared)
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

// The caller holds the row lock until commit, including during token validation.
async fn write_locked(conn: &mut PgConnection, row: &Record) -> Result<()> {
    let _: String = sqlx::query_scalar(
        "UPDATE schedlock_triggers SET
        state = $1, scheduled_at = $2, available_at = $3, resume_at = $4,
        lease_id = $5, locked_until = $6, retries = $7, last_error = $8, lease_owner = CASE WHEN $5::varchar IS NULL THEN NULL ELSE lease_owner END,
        completed_at = CASE WHEN $1='Completed' THEN clock_timestamp() END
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
        .map_err(insert_error)?;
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
        self.claim_for(&Worker::default(), limit, ttl).await
    }

    async fn claim_for(&self, worker: &Worker, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        let route = &worker.route;
        validate_claim(Utc::now(), ttl)?;
        let cap = self.queue_cap(route.queue()).await?;
        if cap > 0 {
            let active: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM schedlock_triggers WHERE queue_name=$1 AND locked_until > statement_timestamp()",
            )
            .bind(route.queue())
            .fetch_one(&self.pool)
            .await
            .map_err(SchedError::store)?;
            if active >= cap {
                return Ok(Vec::new());
            }
        }
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        // Limited queues serialize admissions and renewals. No queue mutex
        // is needed for the immutable, unlimited default or cap=0 queues.
        let (limit, pre_at) = if cap == 0 {
            (limit, None)
        } else {
            let at: Timestamp = sqlx::query_scalar(
                "SELECT statement_timestamp() FROM schedlock_queues WHERE name=$1 FOR NO KEY UPDATE",
            )
            .bind(route.queue())
            .fetch_one(&mut *tx)
            .await
            .map_err(SchedError::store)?;
            let active: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM schedlock_triggers WHERE queue_name=$1 AND locked_until>$2",
            )
            .bind(route.queue())
            .bind(at)
            .fetch_one(&mut *tx)
            .await
            .map_err(SchedError::store)?;
            (i64::from(limit).min((cap - active).max(0)) as u32, Some(at))
        };
        if limit == 0 {
            tx.rollback().await.map_err(SchedError::store)?;
            return Ok(Vec::new());
        }
        let rows = if let Some(at) = pre_at {
            sqlx::query(
                "SELECT *, $5::timestamptz AS _now FROM schedlock_triggers
                WHERE queue_name=$1 AND partition_id=$2 AND min_revision<=$3 AND due_at<=$5
                ORDER BY due_at, id LIMIT $4 FOR UPDATE SKIP LOCKED",
            )
            .bind(route.queue())
            .bind(i32::from(route.partition()))
            .bind(i32::from(route.revision()))
            .bind(i64::from(limit))
            .bind(at)
            .fetch_all(&mut *tx)
            .await
            .map_err(SchedError::store)?
        } else {
            sqlx::query(
                "SELECT *, statement_timestamp() AS _now FROM schedlock_triggers
                WHERE queue_name=$1 AND partition_id=$2 AND min_revision<=$3 AND due_at<=statement_timestamp()
                ORDER BY due_at, id LIMIT $4 FOR UPDATE SKIP LOCKED",
            )
            .bind(route.queue())
            .bind(i32::from(route.partition()))
            .bind(i32::from(route.revision()))
            .bind(i64::from(limit))
            .fetch_all(&mut *tx)
            .await
            .map_err(SchedError::store)?
        };
        if rows.is_empty() {
            tx.rollback().await.map_err(SchedError::store)?;
            return Ok(Vec::new());
        }
        let at: Timestamp = match pre_at {
            Some(at) => at,
            None => rows[0].try_get("_now").map_err(SchedError::store)?,
        };
        validate_claim(at, ttl)?;
        let mut claims = Vec::with_capacity(rows.len());
        let mut changes = Vec::with_capacity(rows.len());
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
                    changes.push((row, event));
                    continue;
                }
                Err(_) => {
                    sqlx::query(
                        "UPDATE schedlock_triggers SET state='DeadLetter',
                        lease_id=NULL, locked_until=NULL, lease_owner=NULL, last_error='invalid stored trigger'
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
            if self.history {
                log_event(&mut tx, &id, &event).await?;
            }
        }
        write_batch(&mut tx, &changes, Some(worker.name()), self.history).await?;
        tx.commit().await.map_err(SchedError::store)?;
        Ok(claims)
    }

    async fn update(&self, lease: Lease, update: Update) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        let raw = sqlx::query(
            "SELECT *, statement_timestamp() AS _now FROM schedlock_triggers WHERE id = $1 FOR UPDATE",
        )
        .bind(lease.id.to_string())
        .fetch_optional(&mut *tx)
        .await
        .map_err(SchedError::store)?
        .ok_or(SchedError::LeaseLost)?;
        let mut at: Timestamp = raw.try_get("_now").map_err(SchedError::store)?;
        let queue_name: String = raw.try_get("queue_name").map_err(SchedError::store)?;
        if matches!(update, Update::Renew(_)) && self.queue_cap(&queue_name).await? > 0 {
            // An uncommitted extension must not make an expired slot appear free.
            at = sqlx::query_scalar(
                "SELECT statement_timestamp() FROM schedlock_queues WHERE name=$1 FOR NO KEY UPDATE",
            )
            .bind(&queue_name)
            .fetch_one(&mut *tx)
            .await
            .map_err(SchedError::store)?;
        }
        let mut record = Record::try_from(Row::from_row(&raw).map_err(SchedError::store)?)?;
        if let Some(event) = record.update_event(lease, at, update, self.jitter)?
            && self.history
        {
            log_event(&mut tx, &lease.id.to_string(), &event).await?;
        }
        write_locked(&mut tx, &record).await?;
        tx.commit().await.map_err(SchedError::store)
    }

    async fn complete_batch(&self, leases: &[Lease]) -> Result<Vec<Result<()>>> {
        if leases.is_empty() {
            return Ok(Vec::new());
        }
        if leases.len() > 512 {
            return Err(SchedError::Invalid("batch exceeds 512 leases"));
        }
        let ids: Vec<String> = leases.iter().map(|lease| lease.id.to_string()).collect();
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        let raw_rows = sqlx::query(
            "SELECT *, statement_timestamp() AS _now FROM schedlock_triggers WHERE id = ANY($1::varchar[]) ORDER BY id FOR UPDATE",
        )
        .bind(&ids)
        .fetch_all(&mut *tx)
        .await
        .map_err(SchedError::store)?;
        if raw_rows.is_empty() {
            tx.rollback().await.map_err(SchedError::store)?;
            return Ok(leases.iter().map(|_| Err(SchedError::LeaseLost)).collect());
        }
        let at: Timestamp = raw_rows[0].try_get("_now").map_err(SchedError::store)?;
        let mut rows = HashMap::new();
        let mut corrupt = HashSet::new();
        for raw in raw_rows {
            let id_str: String = raw.try_get("id").map_err(SchedError::store)?;
            let id = Uuid::parse_str(&id_str).map_err(SchedError::store)?;
            match Row::from_row(&raw)
                .map_err(SchedError::store)
                .and_then(Record::try_from)
            {
                Ok(row) => {
                    rows.insert(row.trigger.id, row);
                }
                Err(_) => {
                    corrupt.insert(id);
                }
            }
        }
        let mut changes = Vec::new();
        let results = leases
            .iter()
            .map(|lease| {
                if corrupt.contains(&lease.id) {
                    return Err(SchedError::Invalid("invalid stored trigger"));
                }
                let row = rows.get_mut(&lease.id).ok_or(SchedError::LeaseLost)?;
                let event = row
                    .update_event(*lease, at, Update::Complete, self.jitter)?
                    .ok_or(SchedError::LeaseLost)?;
                changes.push((rows.remove(&lease.id).unwrap(), event));
                Ok(())
            })
            .collect();
        write_batch(&mut tx, &changes, None, self.history).await?;
        tx.commit().await.map_err(SchedError::store)?;
        Ok(results)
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
        let raw = sqlx::query(
            "SELECT *, statement_timestamp() AS _now FROM schedlock_triggers WHERE id = $1 FOR UPDATE",
        )
        .bind(&key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(SchedError::store)?
        .ok_or(SchedError::Invalid("unknown trigger"))?;
        let at: Timestamp = raw.try_get("_now").map_err(SchedError::store)?;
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
                    completed_at=clock_timestamp(), resume_at=NULL WHERE id = $1",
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
            sqlx::query(
                "UPDATE schedlock_triggers SET
                    state = $1, scheduled_at = $2, available_at = $3, resume_at = $4,
                    lease_id = $5, locked_until = $6, retries = $7, last_error = $8,
                    lease_owner = CASE WHEN $5::varchar IS NULL THEN NULL ELSE lease_owner END,
                    completed_at = CASE WHEN $1='Completed' THEN clock_timestamp() END,
                    control = $9, definition = $10
                 WHERE id = $11",
            )
            .bind(row.state.as_str())
            .bind(row.scheduled_at)
            .bind(row.available_at)
            .bind(row.resume_at)
            .bind(row.lease_id.map(|id| id.to_string()))
            .bind(row.locked_until)
            .bind(row.retries as i32)
            .bind(&row.last_error)
            .bind(control.as_str())
            .bind(Json(&row.trigger))
            .bind(&key)
            .execute(&mut *tx)
            .await
            .map_err(SchedError::store)?;
            event
        };
        if self.history {
            log_event(&mut tx, &key, &event).await?;
        }
        tx.commit().await.map_err(SchedError::store)
    }

    async fn list(
        &self,
        state: Option<State>,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Summary>> {
        let after = after.map(|id| id.to_string()).unwrap_or_default();
        let limit = i64::from(limit.min(1000));
        let entries = if let Some(state) = state {
            sqlx::query_as::<_, (String, String, String, Timestamp)>(
                "SELECT id, state, control, scheduled_at FROM schedlock_triggers
                 WHERE state = $1 AND id > $2 ORDER BY id LIMIT $3",
            )
            .bind(state.as_str())
            .bind(&after)
            .bind(limit)
            .fetch_all(&self.pool)
            .await
            .map_err(SchedError::store)?
        } else {
            sqlx::query_as::<_, (String, String, String, Timestamp)>(
                "SELECT id, state, control, scheduled_at FROM schedlock_triggers
                 WHERE id > $1 ORDER BY id LIMIT $2",
            )
            .bind(&after)
            .bind(limit)
            .fetch_all(&self.pool)
            .await
            .map_err(SchedError::store)?
        };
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

    async fn purge_completed_before(&self, before: Timestamp) -> Result<u64> {
        Ok(sqlx::query(
            "DELETE FROM schedlock_triggers WHERE id IN (
                SELECT id FROM schedlock_triggers
                WHERE state='Completed' AND registration IS NULL AND completed_at < $1
                ORDER BY completed_at, id LIMIT 1000 FOR UPDATE SKIP LOCKED
            )",
        )
        .bind(before)
        .execute(&self.pool)
        .await
        .map_err(SchedError::store)?
        .rows_affected())
    }

    async fn prune_history(&self, before: Timestamp) -> Result<u64> {
        Ok(sqlx::query("DELETE FROM schedlock_history WHERE seq IN (SELECT seq FROM schedlock_history WHERE recorded_at < $1 ORDER BY recorded_at, seq LIMIT 1000)").bind(before).execute(&self.pool).await.map_err(SchedError::store)?.rows_affected())
    }
}

// Only called for rows already held FOR UPDATE in this transaction.
async fn write_batch(
    conn: &mut PgConnection,
    changes: &[(Record, Event)],
    owner: Option<&str>,
    history: bool,
) -> Result<()> {
    for batch in changes.chunks(512) {
        let mut ids = Vec::with_capacity(batch.len());
        let mut states = Vec::with_capacity(batch.len());
        let mut scheduled_ats = Vec::with_capacity(batch.len());
        let mut available_ats = Vec::with_capacity(batch.len());
        let mut resume_ats = Vec::with_capacity(batch.len());
        let mut lease_ids = Vec::with_capacity(batch.len());
        let mut locked_untils = Vec::with_capacity(batch.len());
        let mut retries = Vec::with_capacity(batch.len());
        let mut last_errors = Vec::with_capacity(batch.len());
        let mut lease_owners = Vec::with_capacity(batch.len());
        let mut completed_ats = Vec::with_capacity(batch.len());
        for (r, event) in batch {
            ids.push(r.trigger.id.to_string());
            states.push(r.state.as_str());
            scheduled_ats.push(r.scheduled_at);
            available_ats.push(r.available_at);
            resume_ats.push(r.resume_at);
            lease_ids.push(r.lease_id.map(|id| id.to_string()));
            locked_untils.push(r.locked_until);
            retries.push(r.retries as i32);
            last_errors.push(r.last_error.as_deref());
            lease_owners.push(r.lease_id.and(owner));
            completed_ats.push((r.state == State::Completed).then_some(event.at));
        }
        sqlx::query(
            "UPDATE schedlock_triggers AS t SET
                state = u.state,
                scheduled_at = u.scheduled_at,
                available_at = u.available_at,
                resume_at = u.resume_at,
                lease_id = u.lease_id,
                locked_until = u.locked_until,
                retries = u.retries,
                last_error = u.last_error,
                lease_owner = u.lease_owner,
                completed_at = u.completed_at
             FROM UNNEST(
                $1::varchar[], $2::varchar[], $3::timestamptz[], $4::timestamptz[],
                $5::timestamptz[], $6::varchar[], $7::timestamptz[], $8::int4[],
                $9::text[], $10::varchar[], $11::timestamptz[]
             ) AS u(
                id, state, scheduled_at, available_at, resume_at,
                lease_id, locked_until, retries, last_error, lease_owner, completed_at
             )
             WHERE t.id = u.id",
        )
        .bind(&ids)
        .bind(&states)
        .bind(&scheduled_ats)
        .bind(&available_ats)
        .bind(&resume_ats)
        .bind(&lease_ids)
        .bind(&locked_untils)
        .bind(&retries)
        .bind(&last_errors)
        .bind(&lease_owners)
        .bind(&completed_ats)
        .execute(&mut *conn)
        .await
        .map_err(SchedError::store)?;

        if history {
            let mut recorded_ats = Vec::with_capacity(batch.len());
            let mut details = Vec::with_capacity(batch.len());
            for (_, event) in batch {
                recorded_ats.push(event.at);
                details.push(Json(event));
            }
            sqlx::query(
                "INSERT INTO schedlock_history (trigger_id, recorded_at, detail)
                 SELECT * FROM UNNEST($1::varchar[], $2::timestamptz[], $3::jsonb[])",
            )
            .bind(&ids)
            .bind(&recorded_ats)
            .bind(&details)
            .execute(&mut *conn)
            .await
            .map_err(SchedError::store)?;
        }
    }
    Ok(())
}

#[async_trait]
impl ClusterStore for PostgresStore {
    async fn declare_queue(&self, route: &Route, max_active: u32) -> Result<()> {
        sqlx::query("INSERT INTO schedlock_queues(name,max_active) VALUES ($1,$2) ON CONFLICT (name) DO NOTHING")
            .bind(route.queue()).bind(i64::from(max_active)).execute(&self.pool).await.map_err(SchedError::store)?;
        let actual: i64 =
            sqlx::query_scalar("SELECT max_active FROM schedlock_queues WHERE name=$1")
                .bind(route.queue())
                .fetch_one(&self.pool)
                .await
                .map_err(SchedError::store)?;
        if actual != i64::from(max_active) {
            return Err(SchedError::Invalid("queue policy mismatch"));
        }
        self.queues
            .write()
            .unwrap()
            .insert(route.queue().to_owned(), actual);
        Ok(())
    }

    async fn register_once(
        &self,
        key: &ScheduleKey,
        route: &Route,
        trigger: Trigger,
    ) -> Result<Uuid> {
        let r = Record::pending(trigger)?;
        if let Some(id) = sqlx::query_scalar::<_, String>(
            "SELECT id FROM schedlock_triggers WHERE registration=$1",
        )
        .bind(key.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(SchedError::store)?
        {
            return Uuid::parse_str(&id).map_err(SchedError::store);
        }
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        sqlx::query("INSERT INTO schedlock_triggers
             (id,definition,state,scheduled_at,available_at,queue_name,partition_id,min_revision,registration)
             VALUES ($1,$2,'Pending',$3,$4,$5,$6,$7,$8) ON CONFLICT (registration) DO NOTHING")
            .bind(r.trigger.id.to_string()).bind(Json(&r.trigger)).bind(r.scheduled_at).bind(r.available_at)
            .bind(route.queue()).bind(i32::from(route.partition())).bind(i32::from(route.revision()))
            .bind(key.as_str()).execute(&mut *tx).await.map_err(insert_error)?;
        let id: String =
            sqlx::query_scalar("SELECT id FROM schedlock_triggers WHERE registration=$1")
                .bind(key.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(SchedError::store)?
                .ok_or(SchedError::Duplicate)?;
        tx.commit().await.map_err(SchedError::store)?;
        Uuid::parse_str(&id).map_err(SchedError::store)
    }

    async fn insert_batch(&self, route: &Route, triggers: Vec<Trigger>) -> Result<()> {
        let rows = triggers
            .into_iter()
            .map(Record::pending)
            .collect::<Result<Vec<_>>>()?;
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        insert_rows(&mut tx, route, &rows).await?;
        tx.commit().await.map_err(SchedError::store)
    }

    async fn owner(&self, id: Uuid) -> Result<Option<String>> {
        sqlx::query_scalar(
            "SELECT lease_owner FROM schedlock_triggers
            WHERE id=$1 AND locked_until>clock_timestamp() AND lease_owner IS NOT NULL",
        )
        .bind(id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(SchedError::store)
    }
}

fn insert_error(e: sqlx::Error) -> SchedError {
    if e.as_database_error()
        .is_some_and(|e| e.is_unique_violation())
    {
        SchedError::Duplicate
    } else {
        SchedError::store(e)
    }
}

async fn insert_rows(conn: &mut PgConnection, route: &Route, rows: &[Record]) -> Result<()> {
    for chunk in rows.chunks(512) {
        let mut q = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "INSERT INTO schedlock_triggers (id,definition,state,scheduled_at,available_at,queue_name,partition_id,min_revision) ",
        );
        q.push_values(chunk, |mut b, r| {
            b.push_bind(r.trigger.id.to_string())
                .push_bind(Json(&r.trigger))
                .push_bind("Pending")
                .push_bind(r.scheduled_at)
                .push_bind(r.available_at)
                .push_bind(route.queue())
                .push_bind(i32::from(route.partition()))
                .push_bind(i32::from(route.revision()));
        });
        q.build()
            .persistent(false)
            .execute(&mut *conn)
            .await
            .map_err(insert_error)?;
    }

    Ok(())
}

#[async_trait]
impl OutboxStore for PostgresStore {
    async fn dispatch(&self, lease: Lease, destination: &Route) -> Result<Uuid> {
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        let key = lease.id.to_string();
        let raw = sqlx::query(
            "SELECT *, statement_timestamp() AS _now FROM schedlock_triggers WHERE id=$1 FOR UPDATE",
        )
        .bind(&key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(SchedError::store)?
        .ok_or(SchedError::LeaseLost)?;
        let at: Timestamp = raw.try_get("_now").map_err(SchedError::store)?;
        let mut source = Record::try_from(Row::from_row(&raw).map_err(SchedError::store)?)?;
        let delivery = Record::pending(source.delivery())?;
        let id = delivery.trigger.id;
        let event = source
            .update_event(lease, at, Update::Complete, self.jitter)?
            .ok_or(SchedError::LeaseLost)?;
        insert_rows(&mut tx, destination, &[delivery]).await?;
        write_locked(&mut tx, &source).await?;
        if self.history {
            log_event(&mut tx, &key, &event).await?;
        }
        tx.commit().await.map_err(SchedError::store)?;
        Ok(id)
    }
}
