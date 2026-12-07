//! MariaDB 10.6+ (InnoDB) backend. Run [`MariaDbStore::migrate`] before starting replicas.
use async_trait::async_trait;
use schedlock_core::*;
use sqlx::{FromRow, Row as _};
use sqlx::{
    MySqlConnection, MySqlPool,
    mysql::{MySqlConnectOptions, MySqlPoolOptions},
    types::Json,
};
use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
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
    include_str!("../migrations/0004_retention.sql")
);

#[derive(Clone)]
pub struct MariaDbStore {
    jitter: Jitter,
    pool: MySqlPool,
}

impl MariaDbStore {
    pub fn new(pool: MySqlPool) -> Self {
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

    /// Connect with a 5-second pool acquisition timeout and server-side statement,
    /// InnoDB lock-wait, and idle-transaction timeouts (`30s`, `5s`, `15s`).
    ///
    /// # Errors
    /// Returns a store error if the URL is invalid or the connection cannot be established.
    pub async fn connect(url: &str) -> Result<Self> {
        let options = MySqlConnectOptions::from_str(url).map_err(SchedError::store)?;
        let pool = MySqlPoolOptions::new()
            .acquire_timeout(Duration::from_secs(5))
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    sqlx::query(
                        "SET SESSION max_statement_time = 30,
                             SESSION innodb_lock_wait_timeout = 5,
                             SESSION idle_transaction_timeout = 15",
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

async fn now(conn: &mut MySqlConnection) -> Result<Timestamp> {
    sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
        .fetch_one(conn)
        .await
        .map_err(SchedError::store)
}

// The caller holds the row lock until commit, including during token validation.
async fn write_locked(conn: &mut MySqlConnection, row: &Record) -> Result<()> {
    sqlx::query(
        "UPDATE schedlock_triggers SET
        state = ?, scheduled_at = ?, available_at = ?, resume_at = ?,
        lease_id = ?, locked_until = ?, retries = ?, last_error = ?, lease_owner = IF(? IS NULL,NULL,lease_owner),
        completed_at = IF(?,UTC_TIMESTAMP(6),NULL)
        WHERE id = ?",
    )
    .bind(row.state.as_str())
    .bind(row.scheduled_at)
    .bind(row.available_at)
    .bind(row.resume_at)
    .bind(row.lease_id.map(|id| id.to_string()))
    .bind(row.locked_until)
    .bind(row.retries as i32)
    .bind(&row.last_error)
    .bind(row.lease_id.map(|id|id.to_string()))
    .bind(row.state==State::Completed)
    .bind(row.trigger.id.to_string())
    .execute(conn)
    .await
    .map_err(SchedError::store)?;
    Ok(())
}

#[async_trait]
impl JobStore for MariaDbStore {
    async fn insert(&self, trigger: Trigger) -> Result<()> {
        let row = Record::pending(trigger)?;
        sqlx::query(
            "INSERT INTO schedlock_triggers
            (id, definition, state, scheduled_at, available_at) VALUES (?, ?, 'Pending', ?, ?)",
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
        sqlx::query_as::<_, Row>("SELECT * FROM schedlock_triggers WHERE id = ?")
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
        // Range scans at REPEATABLE READ can gap-lock concurrent inserts.
        use sqlx::Acquire;
        let mut conn = self.pool.acquire().await.map_err(SchedError::store)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *conn)
            .await
            .map_err(SchedError::store)?;
        let mut tx = conn.begin().await.map_err(SchedError::store)?;
        // Limited queues serialize admissions and renewals. No queue mutex
        // is needed for the immutable, unlimited default queue.
        let cap = if route.queue() == "default" {
            0
        } else {
            let declared = sqlx::query_scalar::<_, i64>(
                "SELECT max_active FROM schedlock_queues WHERE name=?",
            )
            .bind(route.queue())
            .fetch_optional(&mut *tx)
            .await
            .map_err(SchedError::store)?
            .ok_or(SchedError::Invalid("unknown queue"))?;
            if declared > 0 {
                sqlx::query("SELECT name FROM schedlock_queues WHERE name=? FOR UPDATE")
                    .bind(route.queue())
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(SchedError::store)?;
            }
            declared
        };
        let at = now(&mut tx).await?;
        validate_claim(at, ttl)?;
        let limit = if cap == 0 {
            limit
        } else {
            let active: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM schedlock_triggers WHERE queue_name=? AND locked_until>?",
            )
            .bind(route.queue())
            .bind(at)
            .fetch_one(&mut *tx)
            .await
            .map_err(SchedError::store)?;
            i64::from(limit).min((cap - active).max(0)) as u32
        };
        if limit == 0 {
            tx.commit().await.map_err(SchedError::store)?;
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT * FROM schedlock_triggers FORCE INDEX (schedlock_due)
            WHERE queue_name=? AND partition_id=? AND min_revision<=? AND due_at<=?
            ORDER BY due_at, id LIMIT ? FOR UPDATE SKIP LOCKED",
        )
        .bind(route.queue())
        .bind(i32::from(route.partition()))
        .bind(i32::from(route.revision()))
        .bind(at)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(SchedError::store)?;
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
                        WHERE id = ?",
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
        write_batch(&mut tx, &changes, Some(worker.name())).await?;
        tx.commit().await.map_err(SchedError::store)?;
        Ok(claims)
    }

    async fn update(&self, lease: Lease, update: Update) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        if matches!(update, Update::Renew(_)) {
            // An uncommitted extension must not make an expired slot appear free.
            sqlx::query(
                "SELECT name FROM schedlock_queues WHERE max_active>0 AND name=
                (SELECT queue_name FROM schedlock_triggers WHERE id=?) FOR UPDATE",
            )
            .bind(lease.id.to_string())
            .fetch_optional(&mut *tx)
            .await
            .map_err(SchedError::store)?;
        }
        let row =
            sqlx::query_as::<_, Row>("SELECT * FROM schedlock_triggers WHERE id = ? FOR UPDATE")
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

    async fn complete_batch(&self, leases: &[Lease]) -> Result<Vec<Result<()>>> {
        if leases.is_empty() {
            return Ok(Vec::new());
        }
        if leases.len() > 512 {
            return Err(SchedError::Invalid("batch exceeds 512 leases"));
        }
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        let mut select = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "SELECT * FROM schedlock_triggers WHERE id IN (",
        );
        let mut ids = select.separated(",");
        for lease in leases {
            ids.push_bind(lease.id.to_string());
        }
        select.push(") ORDER BY id FOR UPDATE");
        let mut rows = HashMap::new();
        let mut corrupt = HashSet::new();
        for raw in select
            .build()
            .persistent(false)
            .fetch_all(&mut *tx)
            .await
            .map_err(SchedError::store)?
        {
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
        let at = now(&mut tx).await?;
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
        write_batch(&mut tx, &changes, None).await?;
        tx.commit().await.map_err(SchedError::store)?;
        Ok(results)
    }
}

async fn log_event(conn: &mut MySqlConnection, id: &str, event: &Event) -> Result<()> {
    sqlx::query("INSERT INTO schedlock_history (trigger_id, recorded_at, detail) VALUES (?, ?, ?)")
        .bind(id)
        .bind(event.at)
        .bind(Json(event))
        .execute(conn)
        .await
        .map_err(SchedError::store)?;
    Ok(())
}

#[async_trait]
impl AdminStore for MariaDbStore {
    async fn administer(&self, id: Uuid, command: Command) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        let key = id.to_string();
        let raw = sqlx::query("SELECT * FROM schedlock_triggers WHERE id = ? FOR UPDATE")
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
                    completed_at=UTC_TIMESTAMP(6), resume_at=NULL WHERE id = ?",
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
            sqlx::query("UPDATE schedlock_triggers SET control = ?, definition = ? WHERE id = ?")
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
             WHERE id > ? AND (state = ? OR ?) ORDER BY id LIMIT ?",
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
            "SELECT seq, detail FROM schedlock_history WHERE trigger_id = ? AND seq > ? ORDER BY seq LIMIT ?")
            .bind(id.to_string()).bind(after).bind(i64::from(limit.min(1000)))
            .fetch_all(&self.pool).await.map_err(SchedError::store)?;
        Ok(entries
            .into_iter()
            .map(|(sequence, Json(event))| HistoryEntry { sequence, event })
            .collect())
    }

    async fn purge_completed_before(&self, before: Timestamp) -> Result<u64> {
        Ok(sqlx::query(
            "DELETE FROM schedlock_triggers
            WHERE state='Completed' AND registration IS NULL AND completed_at < ?
            ORDER BY completed_at, id LIMIT 1000",
        )
        .bind(before)
        .execute(&self.pool)
        .await
        .map_err(SchedError::store)?
        .rows_affected())
    }

    async fn prune_history(&self, before: Timestamp) -> Result<u64> {
        Ok(sqlx::query("DELETE FROM schedlock_history WHERE recorded_at < ? ORDER BY recorded_at, seq LIMIT 1000").bind(before).execute(&self.pool).await.map_err(SchedError::store)?.rows_affected())
    }
}

// Only called for rows already held FOR UPDATE in this transaction.
async fn write_batch(
    conn: &mut MySqlConnection,
    changes: &[(Record, Event)],
    owner: Option<&str>,
) -> Result<()> {
    for batch in changes.chunks(512) {
        let mut write=sqlx::QueryBuilder::<sqlx::MySql>::new(
            "INSERT INTO schedlock_triggers
             (id, definition, state, scheduled_at, available_at, resume_at, lease_id, locked_until, retries, last_error, lease_owner) ");
        write.push_values(batch, |mut b, (r, _)| {
            b.push_bind(r.trigger.id.to_string())
                .push_bind(Json(&r.trigger))
                .push_bind(r.state.as_str())
                .push_bind(r.scheduled_at)
                .push_bind(r.available_at)
                .push_bind(r.resume_at)
                .push_bind(r.lease_id.map(|id| id.to_string()))
                .push_bind(r.locked_until)
                .push_bind(r.retries as i32)
                .push_bind(&r.last_error)
                .push_bind(r.lease_id.and(owner));
        });
        write.push(
            " ON DUPLICATE KEY UPDATE state=VALUES(state),
            scheduled_at=VALUES(scheduled_at),
            available_at=VALUES(available_at),
            resume_at=VALUES(resume_at),
            lease_id=VALUES(lease_id),
            locked_until=VALUES(locked_until),
            retries=VALUES(retries),
            last_error=VALUES(last_error),
            lease_owner=VALUES(lease_owner),
            completed_at=IF(VALUES(state)='Completed',UTC_TIMESTAMP(6),NULL)",
        );
        write
            .build()
            .persistent(false)
            .execute(&mut *conn)
            .await
            .map_err(SchedError::store)?;
        let mut log = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "INSERT INTO schedlock_history (trigger_id, recorded_at, detail) ",
        );
        log.push_values(batch, |mut b, (r, event)| {
            b.push_bind(r.trigger.id.to_string())
                .push_bind(event.at)
                .push_bind(Json(event));
        });
        log.build()
            .persistent(false)
            .execute(&mut *conn)
            .await
            .map_err(SchedError::store)?;
    }
    Ok(())
}

#[async_trait]
impl ClusterStore for MariaDbStore {
    async fn declare_queue(&self, route: &Route, max_active: u32) -> Result<()> {
        sqlx::query("INSERT INTO schedlock_queues(name,max_active) VALUES (?,?) ON DUPLICATE KEY UPDATE name=name")
            .bind(route.queue()).bind(i64::from(max_active)).execute(&self.pool).await.map_err(SchedError::store)?;
        let actual: i64 =
            sqlx::query_scalar("SELECT max_active FROM schedlock_queues WHERE name=?")
                .bind(route.queue())
                .fetch_one(&self.pool)
                .await
                .map_err(SchedError::store)?;
        if actual != i64::from(max_active) {
            return Err(SchedError::Invalid("queue policy mismatch"));
        }
        Ok(())
    }

    async fn register_once(
        &self,
        key: &ScheduleKey,
        route: &Route,
        trigger: Trigger,
    ) -> Result<Uuid> {
        let r = Record::pending(trigger)?;
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        sqlx::query("INSERT INTO schedlock_triggers
             (id,definition,state,scheduled_at,available_at,queue_name,partition_id,min_revision,registration)
             VALUES (?,?,'Pending',?,?,?,?,?,?) ON DUPLICATE KEY UPDATE id=id")
            .bind(r.trigger.id.to_string()).bind(Json(&r.trigger)).bind(r.scheduled_at).bind(r.available_at)
            .bind(route.queue()).bind(i32::from(route.partition())).bind(i32::from(route.revision()))
            .bind(key.as_str()).execute(&mut *tx).await.map_err(insert_error)?;
        let id: String =
            sqlx::query_scalar("SELECT id FROM schedlock_triggers WHERE registration=?")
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
            WHERE id=? AND locked_until>UTC_TIMESTAMP(6) AND lease_owner IS NOT NULL",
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

async fn insert_rows(conn: &mut MySqlConnection, route: &Route, rows: &[Record]) -> Result<()> {
    for chunk in rows.chunks(512) {
        let mut q = sqlx::QueryBuilder::<sqlx::MySql>::new(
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
impl OutboxStore for MariaDbStore {
    async fn dispatch(&self, lease: Lease, destination: &Route) -> Result<Uuid> {
        let mut tx = self.pool.begin().await.map_err(SchedError::store)?;
        let key = lease.id.to_string();
        let source =
            sqlx::query_as::<_, Row>("SELECT * FROM schedlock_triggers WHERE id=? FOR UPDATE")
                .bind(&key)
                .fetch_optional(&mut *tx)
                .await
                .map_err(SchedError::store)?
                .ok_or(SchedError::LeaseLost)?;
        let mut source = Record::try_from(source)?;
        let delivery = Record::pending(source.delivery())?;
        let id = delivery.trigger.id;
        let event = source
            .update_event(lease, now(&mut tx).await?, Update::Complete, self.jitter)?
            .ok_or(SchedError::LeaseLost)?;
        insert_rows(&mut tx, destination, &[delivery]).await?;
        write_locked(&mut tx, &source).await?;
        log_event(&mut tx, &key, &event).await?;
        tx.commit().await.map_err(SchedError::store)?;
        Ok(id)
    }
}
