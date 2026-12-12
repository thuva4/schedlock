//! MariaDB 10.6+ (InnoDB) backend. Run [`MariaDbStore::migrate`] before starting replicas.
use async_trait::async_trait;
use schedlock_core::*;
use sqlx::{
    Acquire, MySqlConnection, MySqlPool,
    mysql::{MySqlConnectOptions, MySqlDatabaseError, MySqlPoolOptions},
    types::Json,
};
use sqlx::{FromRow, Row as _};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    str::FromStr,
    sync::{Arc, RwLock},
    time::Duration,
};

pub use sqlx;

/// Optional SQL for a dedicated high-throughput database after migration 0008.
/// Reduces index maintenance at the cost of slower administration queries.
/// Apply separately during provisioning, before starting workers.
pub const THROUGHPUT_PROFILE: &str = include_str!("../profiles/throughput.sql");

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
    include_str!("../migrations/0005_indexes.sql"),
    "\n",
    include_str!("../migrations/0006_scale.sql"),
    "\n",
    include_str!("../migrations/0007_revision.sql"),
    "\n",
    include_str!("../migrations/0008_queue_access.sql")
);

#[derive(Clone)]
pub struct MariaDbStore {
    jitter: Jitter,
    pool: MySqlPool,
    session_read_committed: bool,
    history: bool,
    queues: Arc<RwLock<HashMap<String, i64>>>,
}

impl MariaDbStore {
    pub fn new(pool: MySqlPool) -> Self {
        Self {
            pool,
            session_read_committed: false,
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

    /// Customize pool sizing and lifetime while keeping session timeouts.
    /// Check writer status on connect and after at least one second idle.
    /// A busy connection can encounter a read-only error on its next write.
    pub fn pool_options() -> MySqlPoolOptions {
        MySqlPoolOptions::new()
            .acquire_timeout(Duration::from_secs(5))
            .max_lifetime(Duration::from_secs(600))
            .idle_timeout(Duration::from_secs(120))
            // Check idle sessions here. A write error retires a busy demoted session.
            .test_before_acquire(false)
            .before_acquire(|conn, meta| {
                Box::pin(async move {
                    if meta.idle_for < Duration::from_secs(1) {
                        return Ok(true);
                    }
                    is_writer(conn).await
                })
            })
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    sqlx::query(
                        "SET SESSION max_statement_time = 30,
                             SESSION innodb_lock_wait_timeout = 5,
                             SESSION idle_transaction_timeout = 15",
                    )
                    .execute(&mut *conn)
                    .await?;
                    if !is_writer(conn).await? {
                        return Err(sqlx::Error::Protocol("read-only scheduler endpoint".into()));
                    }
                    sqlx::query("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
                        .execute(conn)
                        .await?;
                    Ok(())
                })
            })
    }

    /// Connect with a 5-second pool acquisition timeout and server-side statement,
    /// InnoDB lock-wait, and idle-transaction timeouts (`30s`, `5s`, `15s`).
    ///
    /// # Errors
    /// Returns a store error if the URL is invalid or the connection cannot be established.
    pub async fn connect(url: &str) -> Result<Self> {
        let options = MySqlConnectOptions::from_str(url).map_err(db_error)?;
        Self::open(options, Self::pool_options()).await
    }

    /// Connect with certificate and hostname verification even when the URL
    /// requests a weaker TLS mode. Refuse read-only servers on new connections.
    /// # Errors
    /// Rejects invalid URLs, connection errors and failed verification.
    pub async fn connect_verified(
        url: &str,
        max_connections: std::num::NonZeroU32,
    ) -> Result<Self> {
        let options = MySqlConnectOptions::from_str(url)
            .map_err(db_error)?
            .ssl_mode(sqlx::mysql::MySqlSslMode::VerifyIdentity);
        Self::open(
            options,
            Self::pool_options().max_connections(max_connections.get()),
        )
        .await
    }

    async fn open(options: MySqlConnectOptions, pool_options: MySqlPoolOptions) -> Result<Self> {
        let pool = pool_options.connect_with(options).await.map_err(db_error)?;
        let mut store = Self::new(pool);
        store.session_read_committed = true;
        Ok(store)
    }

    /// # Errors
    /// Returns a store error if migration or schema verification fails.
    pub async fn migrate(&self) -> Result<()> {
        sqlx::migrate!()
            .run(&self.pool)
            .await
            .map_err(SchedError::store)
    }
    // A database-side cutover keeps every replica on the same lock. Existing
    // queues continue using the original mutex until the guard is provisioned.
    async fn lock_queue(conn: &mut MySqlConnection, queue: &str) -> Result<()> {
        let guard = sqlx::query("SELECT name FROM schedlock_queue_guards WHERE name=? FOR UPDATE")
            .bind(queue)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_error)?;
        if guard.is_none() {
            sqlx::query("SELECT name FROM schedlock_queues WHERE name=? FOR UPDATE")
                .bind(queue)
                .fetch_optional(conn)
                .await
                .map_err(db_error)?
                .ok_or(SchedError::Invalid("unknown queue"))?;
        }
        Ok(())
    }

    async fn queue_cap<'e>(
        &self,
        queue: &str,
        conn: impl sqlx::Executor<'e, Database = sqlx::MySql>,
    ) -> Result<i64> {
        if let Some(&cap) = self.queues.read().unwrap().get(queue) {
            return Ok(cap);
        }
        let declared =
            sqlx::query_scalar::<_, i64>("SELECT max_active FROM schedlock_queues WHERE name=?")
                .bind(queue)
                .fetch_optional(conn)
                .await
                .map_err(db_error)?
                .ok_or(SchedError::Invalid("unknown queue"))?;
        self.queues
            .write()
            .unwrap()
            .insert(queue.to_owned(), declared);
        Ok(declared)
    }
}

async fn is_writer(conn: &mut MySqlConnection) -> sqlx::Result<bool> {
    let read_only: i64 =
        sqlx::query_scalar("SELECT CAST((@@global.read_only OR @@session.tx_read_only) AS SIGNED)")
            .fetch_one(conn)
            .await?;
    Ok(read_only == 0)
}

fn db_error(err: sqlx::Error) -> SchedError {
    let Some(db) = err.as_database_error() else {
        return match err {
            sqlx::Error::PoolTimedOut => SchedError::database("pool_timeout".into(), true, err),
            sqlx::Error::Io(_) => SchedError::database("connection_io".into(), true, err),
            sqlx::Error::PoolClosed => SchedError::database("pool_closed".into(), false, err),
            sqlx::Error::Tls(_) => SchedError::database("tls".into(), false, err),
            sqlx::Error::Configuration(_)
            | sqlx::Error::ColumnNotFound(_)
            | sqlx::Error::ColumnDecode { .. }
            | sqlx::Error::Decode(_)
            | sqlx::Error::Encode(_) => {
                SchedError::database("schema_or_configuration".into(), false, err)
            }
            _ => SchedError::store(err),
        };
    };
    let number = db
        .try_downcast_ref::<MySqlDatabaseError>()
        .map_or(0, |e| e.number());
    let code = number.to_string();
    let permanent = matches!(
        db.code().as_deref().and_then(|s| s.get(..2)),
        Some("22" | "23" | "28" | "42" | "0A")
    ) || matches!(
        number,
        1044 | 1045 | 1049 | 1054 | 1142 | 1146 | 1264 | 1366 | 1406 | 1451 | 1452 | 4025
    );
    SchedError::database(code, !permanent, err)
}

fn is_transient_maria(err: &SchedError) -> bool {
    matches!(err.diagnostic_code(), "1213" | "1205")
}

async fn retry_transient<T, F, Fut>(mut op: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let delays_ms = [10u64, 25];
    let mut attempt = 0usize;
    loop {
        match op().await {
            Ok(v) => return Ok(v),
            Err(err) if attempt < delays_ms.len() && is_transient_maria(&err) => {
                let cap = delays_ms[attempt];
                let ms = (cap / 2) + (u64::from(Uuid::new_v4().as_bytes()[0]) % (cap / 2 + 1));
                tokio::time::sleep(Duration::from_millis(ms)).await;
                attempt += 1;
            }
            Err(err) => return Err(err),
        }
    }
}

// Keep the checkout until the operation (including commit) has returned.
// A demoted connection can still pass SQLx's ping on release.
macro_rules! retry_write {
    ($store:expr, |$conn:ident| $op:block) => {
        retry_transient(|| async {
            let mut session = $store.pool.acquire().await.map_err(db_error)?;
            let $conn: &mut MySqlConnection = &mut session;
            let result: Result<_> = (async $op).await;
            if let Err(err) = &result
                && matches!(err.diagnostic_code(), "1290" | "1792")
            {
                session.close_on_drop();
            }
            result
        })
    };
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
    .map_err(db_error)?;
    Ok(())
}

#[async_trait]
impl JobStore for MariaDbStore {
    fn supports_handler_batches(&self) -> bool {
        true
    }

    async fn insert(&self, trigger: Trigger) -> Result<()> {
        let row = Record::pending(trigger)?;
        retry_write!(self, |conn| {
            if row.trigger.priority == Priority::Normal {
                sqlx::query(
                    "INSERT INTO schedlock_triggers
                    (id, definition, state, scheduled_at, available_at) VALUES (?, ?, 'Pending', ?, ?)",
                )
                .bind(row.trigger.id.to_string())
                .bind(Json(&row.trigger))
                .bind(row.scheduled_at)
                .bind(row.available_at)
                .execute(conn)
                .await
                .map_err(insert_error)?;
            } else {
                sqlx::query(
                    "INSERT INTO schedlock_triggers
                    (id, definition, state, scheduled_at, available_at, priority) VALUES (?, ?, 'Pending', ?, ?, ?)",
                )
                .bind(row.trigger.id.to_string())
                .bind(Json(&row.trigger))
                .bind(row.scheduled_at)
                .bind(row.available_at)
                .bind(row.trigger.priority.rank())
                .execute(conn)
                .await
                .map_err(insert_error)?;
            }
            Ok(())
        })
        .await
    }

    async fn get(&self, id: Uuid) -> Result<Option<Record>> {
        sqlx::query_as::<_, Row>("SELECT * FROM schedlock_triggers WHERE id = ?")
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(db_error)?
            .map(Record::try_from)
            .transpose()
    }

    async fn claim_due_triggers(&self, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        self.claim_for(&Worker::default(), limit, ttl).await
    }

    async fn claim_for(&self, worker: &Worker, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        Ok(self
            .claim_with_context(worker, limit, ttl)
            .await?
            .into_iter()
            .map(|(claim, _)| claim)
            .collect())
    }

    async fn claim_with_context(
        &self,
        worker: &Worker,
        limit: u32,
        ttl: Duration,
    ) -> Result<Vec<(Claim, Option<TraceCarrier>)>> {
        validate_claim(Utc::now(), ttl)?;
        retry_write!(self, |conn| {
            self.claim_for_once(conn, worker, limit, ttl).await
        })
        .await
    }

    async fn update(&self, lease: Lease, update: Update) -> Result<()> {
        retry_write!(self, |conn| {
            self.update_once(conn, lease, update.clone()).await
        })
        .await
    }

    async fn complete_batch(&self, leases: &[Lease]) -> Result<Vec<Result<()>>> {
        if leases.is_empty() {
            return Ok(Vec::new());
        }
        if leases.len() > 512 {
            return Err(SchedError::Invalid("batch exceeds 512 leases"));
        }
        retry_write!(self, |conn| {
            self.complete_batch_once(conn, leases).await
        })
        .await
    }
}

impl MariaDbStore {
    async fn claim_for_once(
        &self,
        conn: &mut MySqlConnection,
        worker: &Worker,
        limit: u32,
        ttl: Duration,
    ) -> Result<Vec<(Claim, Option<TraceCarrier>)>> {
        let route = &worker.route;
        let cap = self.queue_cap(route.queue(), &mut *conn).await?;
        if cap > 0 {
            let active: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM schedlock_triggers WHERE queue_name=? AND locked_until > UTC_TIMESTAMP(6)",
            )
            .bind(route.queue())
            .fetch_one(&mut *conn)
            .await
            .map_err(db_error)?;
            if active >= cap {
                return Ok(Vec::new());
            }
        }
        // Range scans at REPEATABLE READ can gap-lock concurrent inserts.
        if !self.session_read_committed {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                .execute(&mut *conn)
                .await
                .map_err(db_error)?;
        }
        let mut tx = conn.begin().await.map_err(db_error)?;
        // Limited queues serialize admissions and renewals. No queue mutex
        // is needed for the immutable, unlimited default or cap=0 queues.
        let limit = if cap == 0 {
            limit
        } else {
            Self::lock_queue(&mut tx, route.queue()).await?;
            let active: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM schedlock_triggers WHERE queue_name=? AND locked_until>UTC_TIMESTAMP(6)")
                .bind(route.queue()).fetch_one(&mut *tx).await.map_err(db_error)?;
            i64::from(limit).min((cap - active).max(0)) as u32
        };
        if limit == 0 {
            tx.rollback().await.map_err(db_error)?;
            return Ok(Vec::new());
        }
        if let Some(token) = worker.partition_token() {
            let until: Option<Timestamp> = sqlx::query_scalar(
                "SELECT locked_until FROM schedlock_partitions WHERE queue_name=? AND partition_id=? AND owner=? AND lease_token=? LOCK IN SHARE MODE")
                .bind(route.queue()).bind(i32::from(route.partition())).bind(worker.name()).bind(token.to_string())
                .fetch_optional(&mut *tx).await.map_err(db_error)?;
            let now: Timestamp = sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
                .fetch_one(&mut *tx)
                .await
                .map_err(db_error)?;
            if until.is_none_or(|expiry| expiry <= now) {
                return Err(SchedError::LeaseLost);
            }
        }
        // IN gives InnoDB four bounded index ranges in one ordered scan.
        // Omitting it can scan future work ahead of a lower priority.
        let query = if route.revision() == 1 {
            "SELECT *, UTC_TIMESTAMP(6) AS _now FROM schedlock_triggers FORCE INDEX (schedlock_revision)
             WHERE queue_name=? AND partition_id=? AND min_revision=?
               AND priority IN (0,1,2,3) AND due_at<=UTC_TIMESTAMP(6)
               AND (? IS NULL OR handler_name IS NULL OR NOT JSON_CONTAINS(?,JSON_QUOTE(CONVERT(handler_name USING utf8mb4))))
             ORDER BY priority,due_at,id LIMIT ? FOR UPDATE SKIP LOCKED"
        } else {
            "SELECT *, UTC_TIMESTAMP(6) AS _now FROM schedlock_triggers FORCE INDEX (schedlock_due)
             WHERE queue_name=? AND partition_id=? AND min_revision<=?
               AND priority IN (0,1,2,3) AND due_at<=UTC_TIMESTAMP(6)
               AND (? IS NULL OR handler_name IS NULL OR NOT JSON_CONTAINS(?,JSON_QUOTE(CONVERT(handler_name USING utf8mb4))))
             ORDER BY priority,due_at,id LIMIT ? FOR UPDATE SKIP LOCKED"
        };
        let excluded =
            (!worker.excluded_handlers().is_empty()).then(|| Json(worker.excluded_handlers()));
        let rows = sqlx::query(query)
            .bind(route.queue())
            .bind(i32::from(route.partition()))
            .bind(i32::from(route.revision()))
            .bind(excluded.as_ref())
            .bind(excluded.as_ref())
            .bind(i64::from(limit))
            .fetch_all(&mut *tx)
            .await
            .map_err(db_error)?;
        if rows.is_empty() {
            tx.rollback().await.map_err(db_error)?;
            return Ok(Vec::new());
        }
        let mut admit = worker.handler_admission();
        let mut claims = Vec::with_capacity(rows.len());
        let mut changes = Vec::with_capacity(rows.len());
        for raw in rows {
            let at: Timestamp = raw.try_get("_now").map_err(db_error)?;
            validate_claim(at, ttl)?;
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
                    if claim.is_some() && !admit(&row.trigger.handler) {
                        continue;
                    }
                    claims.extend(claim.map(|c| (c, row.trigger.trace_context())));
                    changes.push((LeaseState::from(row), event));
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
                    .map_err(db_error)?;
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
        tx.commit().await.map_err(db_error)?;
        Ok(claims)
    }

    async fn update_once(
        &self,
        conn: &mut MySqlConnection,
        lease: Lease,
        update: Update,
    ) -> Result<()> {
        if matches!(update, Update::Complete) {
            return self
                .complete_batch_once(conn, &[lease])
                .await?
                .pop()
                .ok_or(SchedError::LeaseLost)?;
        }
        let mut tx = conn.begin().await.map_err(db_error)?;
        let key = lease.id.to_string();
        if let Update::Renew(ttl) = update {
            // Lock first. Sample database time after any waits, including cap admission.
            let queue: String = sqlx::query_scalar(
                "SELECT CONVERT(queue_name USING utf8mb4) FROM schedlock_triggers WHERE id=? AND state='Running' AND lease_id=? FOR UPDATE")
                .bind(&key).bind(lease.token.to_string()).fetch_optional(&mut *tx).await.map_err(db_error)?
                .ok_or(SchedError::LeaseLost)?;
            if self.queue_cap(&queue, &mut *tx).await? > 0 {
                Self::lock_queue(&mut tx, &queue).await?;
            }
            let at: Timestamp = sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
                .fetch_one(&mut *tx)
                .await
                .map_err(db_error)?;
            validate_claim(at, ttl)?;
            let until = at + chrono::TimeDelta::microseconds(ttl.as_micros() as i64);
            let rows = sqlx::query("UPDATE schedlock_triggers SET locked_until=GREATEST(locked_until, ?) WHERE id=? AND locked_until>?")
                .bind(until).bind(key).bind(at).execute(&mut *tx).await.map_err(db_error)?.rows_affected();
            if rows == 0 {
                return Err(SchedError::LeaseLost);
            }
            return tx.commit().await.map_err(db_error);
        }
        let raw = sqlx::query("SELECT * FROM schedlock_triggers WHERE id = ? FOR UPDATE")
            .bind(key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?
            .ok_or(SchedError::LeaseLost)?;
        let at: Timestamp = sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
            .fetch_one(&mut *tx)
            .await
            .map_err(db_error)?;
        let mut record = Record::try_from(Row::from_row(&raw).map_err(SchedError::store)?)?;
        if let Some(event) = record.update_event(lease, at, update, self.jitter)?
            && self.history
        {
            log_event(&mut tx, &lease.id.to_string(), &event).await?;
        }
        write_locked(&mut tx, &record).await?;
        tx.commit().await.map_err(db_error)
    }

    async fn complete_batch_once(
        &self,
        conn: &mut MySqlConnection,
        leases: &[Lease],
    ) -> Result<Vec<Result<()>>> {
        let mut tx = conn.begin().await.map_err(db_error)?;
        let mut select = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "SELECT id, state, scheduled_at, available_at, resume_at, lease_id, locked_until, retries, last_error FROM schedlock_triggers WHERE id IN (",
        );
        let mut ids = select.separated(",");
        for lease in leases {
            ids.push_bind(lease.id.to_string());
        }
        select.push(") ORDER BY id FOR UPDATE");
        let raw_rows = select
            .build()
            .persistent(false)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_error)?;
        if raw_rows.is_empty() {
            tx.rollback().await.map_err(db_error)?;
            return Ok(leases.iter().map(|_| Err(SchedError::LeaseLost)).collect());
        }
        let at: Timestamp = sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
            .fetch_one(&mut *tx)
            .await
            .map_err(db_error)?;
        let mut rows = HashMap::new();
        let mut corrupt = HashSet::new();
        for raw in raw_rows {
            let id_str: String = raw.try_get("id").map_err(SchedError::store)?;
            let id = Uuid::parse_str(&id_str).map_err(SchedError::store)?;
            let decode = || -> Result<LeaseState> {
                Ok(LeaseState {
                    id,
                    state: raw
                        .try_get::<String, _>("state")
                        .map_err(db_error)?
                        .parse()?,
                    scheduled_at: raw.try_get("scheduled_at").map_err(db_error)?,
                    available_at: raw.try_get("available_at").map_err(db_error)?,
                    resume_at: raw.try_get("resume_at").map_err(db_error)?,
                    lease_id: raw
                        .try_get::<Option<String>, _>("lease_id")
                        .map_err(db_error)?
                        .map(|v| Uuid::parse_str(&v))
                        .transpose()
                        .map_err(SchedError::store)?,
                    locked_until: raw.try_get("locked_until").map_err(db_error)?,
                    retries: raw
                        .try_get::<i32, _>("retries")
                        .map_err(db_error)?
                        .try_into()
                        .map_err(SchedError::store)?,
                    last_error: raw.try_get("last_error").map_err(db_error)?,
                })
            };
            match decode() {
                Ok(row) => {
                    rows.insert(id, row);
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
                let event = row.complete(*lease, at)?;
                changes.push((rows.remove(&lease.id).unwrap(), event));
                Ok(())
            })
            .collect();
        write_batch(&mut tx, &changes, None, self.history).await?;
        tx.commit().await.map_err(db_error)?;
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
        .map_err(db_error)?;
    Ok(())
}

#[async_trait]
impl AdminStore for MariaDbStore {
    async fn retention_time(&self) -> Result<Timestamp> {
        sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
            .fetch_one(&self.pool)
            .await
            .map_err(db_error)
    }

    async fn administer(&self, id: Uuid, command: Command) -> Result<()> {
        retry_write!(self, |conn| {
            self.administer_once(conn, id, command.clone()).await
        })
        .await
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
                 WHERE state = ? AND id > ? ORDER BY id LIMIT ?",
            )
            .bind(state.as_str())
            .bind(&after)
            .bind(limit)
            .fetch_all(&self.pool)
            .await
            .map_err(db_error)?
        } else {
            sqlx::query_as::<_, (String, String, String, Timestamp)>(
                "SELECT id, state, control, scheduled_at FROM schedlock_triggers
                 WHERE id > ? ORDER BY id LIMIT ?",
            )
            .bind(&after)
            .bind(limit)
            .fetch_all(&self.pool)
            .await
            .map_err(db_error)?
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
            "SELECT seq, detail FROM schedlock_history WHERE trigger_id = ? AND seq > ? ORDER BY seq LIMIT ?")
            .bind(id.to_string()).bind(after).bind(i64::from(limit.min(1000)))
            .fetch_all(&self.pool).await.map_err(db_error)?;
        Ok(entries
            .into_iter()
            .map(|(sequence, Json(event))| HistoryEntry { sequence, event })
            .collect())
    }

    async fn purge_completed_before(&self, before: Timestamp) -> Result<u64> {
        retry_write!(self, |conn| {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                .execute(&mut *conn)
                .await
                .map_err(db_error)?;
            let mut tx = conn.begin().await.map_err(db_error)?;
            let keys = sqlx::query_scalar::<_, String>(
                "SELECT id FROM schedlock_triggers
                WHERE state='Completed' AND registration IS NULL AND completed_at < ?
                ORDER BY completed_at, id LIMIT 1000 FOR UPDATE SKIP LOCKED",
            )
            .bind(before)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_error)?;
            if keys.is_empty() {
                tx.rollback().await.map_err(db_error)?;
                return Ok(0);
            }
            let mut delete = sqlx::QueryBuilder::<sqlx::MySql>::new(
                "DELETE FROM schedlock_triggers WHERE id IN (",
            );
            let mut ids = delete.separated(",");
            for key in keys {
                ids.push_bind(key);
            }
            let rows = delete
                .push(")")
                .build()
                .persistent(false)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?
                .rows_affected();
            tx.commit().await.map_err(db_error)?;
            Ok(rows)
        })
        .await
    }

    async fn prune_history(&self, before: Timestamp) -> Result<u64> {
        retry_write!(self, |conn| {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                .execute(&mut *conn)
                .await
                .map_err(db_error)?;
            let mut tx = conn.begin().await.map_err(db_error)?;
            let keys = sqlx::query_scalar::<_, i64>("SELECT seq FROM schedlock_history WHERE recorded_at < ? ORDER BY recorded_at, seq LIMIT 1000 FOR UPDATE SKIP LOCKED")
                .bind(before).fetch_all(&mut *tx).await.map_err(db_error)?;
            if keys.is_empty() { tx.rollback().await.map_err(db_error)?; return Ok(0); }
            let mut delete = sqlx::QueryBuilder::<sqlx::MySql>::new("DELETE FROM schedlock_history WHERE seq IN (");
            let mut ids = delete.separated(",");
            for key in keys { ids.push_bind(key); }
            let rows = delete.push(")").build().persistent(false).execute(&mut *tx).await.map_err(db_error)?.rows_affected();
            tx.commit().await.map_err(db_error)?;
            Ok(rows)
        })
        .await
    }
}

impl MariaDbStore {
    async fn administer_once(
        &self,
        conn: &mut MySqlConnection,
        id: Uuid,
        command: Command,
    ) -> Result<()> {
        let mut tx = conn.begin().await.map_err(db_error)?;
        let key = id.to_string();
        let raw = sqlx::query("SELECT * FROM schedlock_triggers WHERE id = ? FOR UPDATE")
            .bind(&key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?
            .ok_or(SchedError::Invalid("unknown trigger"))?;
        let at: Timestamp = sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
            .fetch_one(&mut *tx)
            .await
            .map_err(db_error)?;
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
            .map_err(db_error)?;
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
                    state = ?, scheduled_at = ?, available_at = ?, resume_at = ?,
                    lease_id = ?, locked_until = ?, retries = ?, last_error = ?,
                    lease_owner = IF(? IS NULL, NULL, lease_owner),
                    completed_at = IF(?, UTC_TIMESTAMP(6), NULL),
                    control = ?, definition = ?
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
            .bind(row.lease_id.map(|id| id.to_string()))
            .bind(row.state == State::Completed)
            .bind(control.as_str())
            .bind(Json(&row.trigger))
            .bind(&key)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            event
        };
        if self.history {
            log_event(&mut tx, &key, &event).await?;
        }
        tx.commit().await.map_err(db_error)
    }
}

fn push_case_opt<'a, T>(
    write: &mut sqlx::QueryBuilder<'a, sqlx::MySql>,
    col: &str,
    entries: impl Iterator<Item = (&'a str, Option<T>)> + Clone,
) where
    T: sqlx::Encode<'a, sqlx::MySql> + sqlx::Type<sqlx::MySql> + Send + 'a,
{
    if entries.clone().all(|(_, v)| v.is_none()) {
        write.push(col).push(" = NULL");
        return;
    }
    write.push(col).push(" = CASE id");
    for (id, value) in entries {
        write.push(" WHEN ").push_bind(id).push(" THEN ");
        match value {
            Some(v) => {
                write.push_bind(v);
            }
            None => {
                write.push("NULL");
            }
        }
    }
    write.push(" END");
}

async fn update_ids(
    conn: &mut MySqlConnection,
    mut write: sqlx::QueryBuilder<'_, sqlx::MySql>,
    batch: &[(LeaseState, Event)],
) -> Result<()> {
    write.push(" WHERE id IN (");
    let mut ids = write.separated(",");
    for (row, _) in batch {
        ids.push_bind(row.id.to_string());
    }
    write
        .push(")")
        .build()
        .persistent(false)
        .execute(conn)
        .await
        .map_err(db_error)?;
    Ok(())
}

// Only called for rows already held FOR UPDATE in this transaction.
async fn write_batch(
    conn: &mut MySqlConnection,
    changes: &[(LeaseState, Event)],
    owner: Option<&str>,
    history: bool,
) -> Result<()> {
    for batch in changes.chunks(128) {
        if batch.len() == 1 {
            let (r, event) = &batch[0];
            sqlx::query(
                "UPDATE schedlock_triggers SET
                    state = ?, scheduled_at = ?, available_at = ?, resume_at = ?,
                    lease_id = ?, locked_until = ?, retries = ?, last_error = ?,
                    lease_owner = ?, completed_at = ?
                 WHERE id = ?",
            )
            .bind(r.state.as_str())
            .bind(r.scheduled_at)
            .bind(r.available_at)
            .bind(r.resume_at)
            .bind(r.lease_id.map(|id| id.to_string()))
            .bind(r.locked_until)
            .bind(r.retries as i32)
            .bind(&r.last_error)
            .bind(r.lease_id.and(owner))
            .bind((r.state == State::Completed).then_some(event.at))
            .bind(r.id.to_string())
            .execute(&mut *conn)
            .await
            .map_err(db_error)?;
        } else if owner.is_none() && batch.iter().all(|(r, _)| r.state == State::Completed) {
            // Final occurrences share a completion time. Keep their original
            // schedule, retry count and diagnostic without rewriting them.
            let mut write = sqlx::QueryBuilder::<sqlx::MySql>::new(
                "UPDATE schedlock_triggers SET state='Completed', lease_id=NULL,
                 locked_until=NULL, lease_owner=NULL, completed_at=",
            );
            write.push_bind(batch[0].1.at);
            update_ids(conn, write, batch).await?;
        } else if owner.is_some()
            && batch.iter().all(|(r, _)| {
                r.state == State::Running
                    && r.resume_at.is_none()
                    && r.locked_until == batch[0].0.locked_until
            })
        {
            // Only the token differs across these leases. Avoid constructing
            // a separate CASE expression for every unchanged column.
            let mut write = sqlx::QueryBuilder::<sqlx::MySql>::new(
                "UPDATE schedlock_triggers SET state='Running', resume_at=NULL,
                 completed_at=NULL, lease_owner=",
            );
            write
                .push_bind(owner)
                .push(", locked_until=")
                .push_bind(batch[0].0.locked_until);
            write.push(", lease_id=CASE id");
            for (row, _) in batch {
                write
                    .push(" WHEN ")
                    .push_bind(row.id.to_string())
                    .push(" THEN ")
                    .push_bind(row.lease_id.map(|token| token.to_string()));
            }
            write.push(" END");
            update_ids(conn, write, batch).await?;
        } else {
            let ids: Vec<String> = batch.iter().map(|(r, _)| r.id.to_string()).collect();
            let lease_ids: Vec<Option<String>> = batch
                .iter()
                .map(|(r, _)| r.lease_id.map(|id| id.to_string()))
                .collect();
            let mut write =
                sqlx::QueryBuilder::<sqlx::MySql>::new("UPDATE schedlock_triggers SET ");
            write.push("state = CASE id");
            for (id, (r, _)) in ids.iter().zip(batch) {
                write
                    .push(" WHEN ")
                    .push_bind(id.clone())
                    .push(" THEN ")
                    .push_bind(r.state.as_str());
            }
            write.push(" END, scheduled_at = CASE id");
            for (id, (r, _)) in ids.iter().zip(batch) {
                write
                    .push(" WHEN ")
                    .push_bind(id.clone())
                    .push(" THEN ")
                    .push_bind(r.scheduled_at);
            }
            write.push(" END, available_at = CASE id");
            for (id, (r, _)) in ids.iter().zip(batch) {
                write
                    .push(" WHEN ")
                    .push_bind(id.clone())
                    .push(" THEN ")
                    .push_bind(r.available_at);
            }
            write.push(" END, ");
            push_case_opt(
                &mut write,
                "resume_at",
                ids.iter()
                    .zip(batch)
                    .map(|(id, (r, _))| (id.as_str(), r.resume_at)),
            );
            write.push(", ");
            push_case_opt(
                &mut write,
                "lease_id",
                ids.iter()
                    .zip(&lease_ids)
                    .map(|(id, lid)| (id.as_str(), lid.as_deref())),
            );
            write.push(", ");
            push_case_opt(
                &mut write,
                "locked_until",
                ids.iter()
                    .zip(batch)
                    .map(|(id, (r, _))| (id.as_str(), r.locked_until)),
            );
            write.push(", retries = CASE id");
            for (id, (r, _)) in ids.iter().zip(batch) {
                write
                    .push(" WHEN ")
                    .push_bind(id.clone())
                    .push(" THEN ")
                    .push_bind(r.retries as i32);
            }
            write.push(" END, ");
            push_case_opt(
                &mut write,
                "last_error",
                ids.iter()
                    .zip(batch)
                    .map(|(id, (r, _))| (id.as_str(), r.last_error.as_deref())),
            );
            write.push(", ");
            push_case_opt(
                &mut write,
                "lease_owner",
                ids.iter()
                    .zip(batch)
                    .map(|(id, (r, _))| (id.as_str(), r.lease_id.and(owner))),
            );
            write.push(", ");
            push_case_opt(
                &mut write,
                "completed_at",
                ids.iter().zip(batch).map(|(id, (r, event))| {
                    (
                        id.as_str(),
                        (r.state == State::Completed).then_some(event.at),
                    )
                }),
            );
            update_ids(conn, write, batch).await?;
        }
        if history {
            let mut log = sqlx::QueryBuilder::<sqlx::MySql>::new(
                "INSERT INTO schedlock_history (trigger_id, recorded_at, detail) ",
            );
            log.push_values(batch, |mut b, (r, event)| {
                b.push_bind(r.id.to_string())
                    .push_bind(event.at)
                    .push_bind(Json(event));
            });
            log.build()
                .persistent(false)
                .execute(&mut *conn)
                .await
                .map_err(db_error)?;
        }
    }
    Ok(())
}

#[async_trait]
impl ClusterStore for MariaDbStore {
    async fn queue_stats(&self, route: &Route) -> Result<QueueStats> {
        let (due, dead, expired, oldest, now) =
            sqlx::query_as::<_, (i64, i64, i64, Option<Timestamp>, Timestamp)>(
                "SELECT due.n,
                (SELECT count(*) FROM schedlock_triggers WHERE queue_name=? AND partition_id=? AND state='DeadLetter'),
                (SELECT count(*) FROM schedlock_triggers WHERE queue_name=? AND partition_id=? AND locked_until<=UTC_TIMESTAMP(6)),
                due.oldest, UTC_TIMESTAMP(6)
             FROM (SELECT count(*) AS n, min(due_at) AS oldest FROM schedlock_triggers FORCE INDEX (schedlock_due)
                   WHERE queue_name=? AND partition_id=? AND priority IN (0,1,2,3) AND due_at<=UTC_TIMESTAMP(6)) due",
            )
            .bind(route.queue()).bind(i32::from(route.partition()))
            .bind(route.queue()).bind(i32::from(route.partition()))
            .bind(route.queue()).bind(i32::from(route.partition()))
            .fetch_one(&self.pool)
            .await
            .map_err(db_error)?;
        Ok(QueueStats::new(
            route,
            due as u64,
            dead as u64,
            expired as u64,
            oldest
                .and_then(|t| (now - t).to_std().ok())
                .unwrap_or_default(),
        ))
    }

    async fn get_by_key(&self, key: &ScheduleKey) -> Result<Option<Uuid>> {
        sqlx::query_scalar::<_, String>("SELECT id FROM schedlock_triggers WHERE registration=?")
            .bind(key.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(db_error)?
            .map(|id| id.parse().map_err(SchedError::store))
            .transpose()
    }

    async fn list_queue(
        &self,
        route: &Route,
        handler: Option<&str>,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Summary>> {
        if handler.is_some_and(|name| name.len() > MAX_HANDLER_LEN) {
            return Ok(Vec::new());
        }
        let sql = if handler.is_some() {
            "SELECT id,state,control,scheduled_at FROM schedlock_triggers WHERE queue_name=? AND partition_id=? AND id>? AND handler_name=? ORDER BY id LIMIT ?"
        } else {
            "SELECT id,state,control,scheduled_at FROM schedlock_triggers WHERE queue_name=? AND partition_id=? AND id>? ORDER BY id LIMIT ?"
        };
        let mut query = sqlx::query_as::<_, (String, String, String, Timestamp)>(sql)
            .bind(route.queue())
            .bind(i32::from(route.partition()))
            .bind(after.map(|v| v.to_string()).unwrap_or_default());
        if let Some(name) = handler {
            query = query.bind(name.as_bytes());
        }
        query
            .bind(i64::from(limit.min(1000)))
            .fetch_all(&self.pool)
            .await
            .map_err(db_error)?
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

    async fn declare_queue(&self, route: &Route, max_active: u32) -> Result<()> {
        let actual: i64 = retry_write!(self, |conn| {
            sqlx::query("INSERT INTO schedlock_queues(name,max_active) VALUES (?,?) ON DUPLICATE KEY UPDATE name=name")
                .bind(route.queue())
                .bind(i64::from(max_active))
                .execute(&mut *conn)
                .await
                .map_err(db_error)?;

            sqlx::query_scalar("SELECT max_active FROM schedlock_queues WHERE name=?")
                .bind(route.queue())
                .fetch_one(conn)
                .await
                .map_err(db_error)
        }).await?;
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
            "SELECT id FROM schedlock_triggers WHERE registration=?",
        )
        .bind(key.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?
        {
            return Uuid::parse_str(&id).map_err(SchedError::store);
        }
        retry_write!(self, |conn| {
            let mut tx = conn.begin().await.map_err(db_error)?;
            sqlx::query("INSERT INTO schedlock_triggers
                 (id,definition,state,scheduled_at,available_at,queue_name,partition_id,min_revision,registration,priority)
                 VALUES (?,?,'Pending',?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE id=id")
                .bind(r.trigger.id.to_string()).bind(Json(&r.trigger)).bind(r.scheduled_at).bind(r.available_at)
                .bind(route.queue()).bind(i32::from(route.partition())).bind(i32::from(route.revision()))
                .bind(key.as_str()).bind(r.trigger.priority.rank())
                .execute(&mut *tx).await.map_err(insert_error)?;
            let id: String =
                sqlx::query_scalar("SELECT id FROM schedlock_triggers WHERE registration=?")
                    .bind(key.as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_error)?
                    .ok_or(SchedError::Duplicate)?;
            tx.commit().await.map_err(db_error)?;
            Uuid::parse_str(&id).map_err(SchedError::store)
        })
        .await
    }

    async fn insert_batch(&self, route: &Route, triggers: Vec<Trigger>) -> Result<()> {
        let rows = triggers
            .into_iter()
            .map(Record::pending)
            .collect::<Result<Vec<_>>>()?;
        retry_write!(self, |conn| {
            let mut tx = conn.begin().await.map_err(db_error)?;
            insert_rows(&mut tx, route, &rows).await?;
            tx.commit().await.map_err(db_error)
        })
        .await
    }

    async fn owner(&self, id: Uuid) -> Result<Option<String>> {
        sqlx::query_scalar(
            "SELECT lease_owner FROM schedlock_triggers
            WHERE id=? AND locked_until>UTC_TIMESTAMP(6) AND lease_owner IS NOT NULL",
        )
        .bind(id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)
    }
}

fn insert_error(e: sqlx::Error) -> SchedError {
    if e.as_database_error()
        .is_some_and(|e| e.is_unique_violation())
    {
        SchedError::Duplicate
    } else {
        db_error(e)
    }
}

async fn insert_rows(conn: &mut MySqlConnection, route: &Route, rows: &[Record]) -> Result<()> {
    for chunk in rows.chunks(512) {
        let mut q = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "INSERT INTO schedlock_triggers (id,definition,state,scheduled_at,available_at,queue_name,partition_id,min_revision,priority) ",
        );
        q.push_values(chunk, |mut b, r| {
            b.push_bind(r.trigger.id.to_string())
                .push_bind(Json(&r.trigger))
                .push_bind("Pending")
                .push_bind(r.scheduled_at)
                .push_bind(r.available_at)
                .push_bind(route.queue())
                .push_bind(i32::from(route.partition()))
                .push_bind(i32::from(route.revision()))
                .push_bind(r.trigger.priority.rank());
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
    async fn validate_destination(&self, destination: &Route) -> Result<()> {
        self.queue_cap(destination.queue(), &self.pool)
            .await
            .map(|_| ())
    }

    async fn dispatch(&self, lease: Lease, destination: &Route) -> Result<Uuid> {
        retry_write!(self, |conn| {
            let mut tx = conn.begin().await.map_err(db_error)?;
            let key = lease.id.to_string();
            let raw = sqlx::query("SELECT * FROM schedlock_triggers WHERE id=? FOR UPDATE")
                .bind(&key)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_error)?
                .ok_or(SchedError::LeaseLost)?;
            let at: Timestamp = sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
                .fetch_one(&mut *tx)
                .await
                .map_err(db_error)?;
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
            tx.commit().await.map_err(db_error)?;
            Ok(id)
        })
        .await
    }
}

#[async_trait]
impl PartitionStore for MariaDbStore {
    async fn acquire_partitions(
        &self,
        queue: &str,
        owner: &str,
        partition_count: u16,
        max_partitions: u16,
        ttl: Duration,
    ) -> Result<Vec<PartitionLease>> {
        if partition_count == 0 || max_partitions == 0 {
            return Err(SchedError::Invalid(
                "partition_count and max_partitions must be positive",
            ));
        }
        let ttl_us = i64::try_from(ttl.as_micros())
            .map_err(|_| SchedError::Invalid("duration too large"))?;
        retry_write!(self, |conn| {
            let mut tx = conn.begin().await.map_err(db_error)?;
            Self::lock_queue(&mut tx,queue).await?;
            let at: Timestamp = sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)").fetch_one(&mut *tx).await.map_err(db_error)?;
            validate_claim(at, ttl)?;
            let expiry = at + chrono::TimeDelta::microseconds(ttl_us);
            // The queue mutex serializes rebalances. Shared locks fence
            // releases while allowing claims on other owners' partitions.
            // Only the following DELETE and upsert need exclusive locks.
            let rows = sqlx::query_as::<_, (i32, String, String, Timestamp)>(
                "SELECT partition_id, owner, lease_token, locked_until
                 FROM schedlock_partitions WHERE queue_name=? LOCK IN SHARE MODE",
            )
            .bind(queue)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_error)?;
            let mut existing = Vec::with_capacity(rows.len());
            for (part, holder, token_str, until) in rows {
                let part = u16::try_from(part)
                    .map_err(|_| SchedError::Invalid("partition_id out of range"))?;
                let token = Uuid::parse_str(&token_str).map_err(SchedError::store)?;
                existing.push((part, holder, token, until));
            }
            let (held, released) =
                compute_partition_rebalance(&existing, owner, partition_count, max_partitions, at);
            if !released.is_empty() {
                let mut del = sqlx::QueryBuilder::<sqlx::MySql>::new(
                    "DELETE FROM schedlock_partitions WHERE queue_name=",
                );
                del.push_bind(queue).push(" AND partition_id IN (");
                let mut sep = del.separated(",");
                for part in &released {
                    sep.push_bind(i32::from(*part));
                }
                del.push(")");
                del.build()
                    .persistent(false)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_error)?;
            }
            let mut leases = Vec::with_capacity(held.len());
            if !held.is_empty() {
                let mut ins = sqlx::QueryBuilder::<sqlx::MySql>::new(
                    "INSERT INTO schedlock_partitions (queue_name, partition_id, owner, lease_token, locked_until) ",
                );
                ins.push_values(&held, |mut b, (part, token)| {
                    b.push_bind(queue)
                        .push_bind(i32::from(*part))
                        .push_bind(owner)
                        .push_bind(token.to_string())
                        .push_bind(expiry);
                });
                ins.push(
                    " ON DUPLICATE KEY UPDATE owner=VALUES(owner), lease_token=VALUES(lease_token), locked_until=VALUES(locked_until)",
                );
                ins.build()
                    .persistent(false)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_error)?;
                for (part, token) in held {
                    leases.push(PartitionLease {
                        queue: queue.to_owned(),
                        partition: part,
                        token,
                    });
                }
            }
            tx.commit().await.map_err(db_error)?;
            Ok(leases)
        })
        .await
    }

    async fn release_partitions(&self, queue: &str, owner: &str) -> Result<()> {
        retry_write!(self, |conn| {
            sqlx::query("DELETE FROM schedlock_partitions WHERE queue_name=? AND owner=?")
                .bind(queue)
                .bind(owner)
                .execute(conn)
                .await
                .map_err(db_error)?;
            Ok(())
        })
        .await
    }

    async fn active_partition_owners(&self, queue: &str) -> Result<Vec<String>> {
        sqlx::query_scalar(
            "SELECT DISTINCT owner FROM schedlock_partitions
             WHERE queue_name=? AND locked_until > UTC_TIMESTAMP(6) ORDER BY owner",
        )
        .bind(queue)
        .fetch_all(&self.pool)
        .await
        .map_err(db_error)
    }
}
