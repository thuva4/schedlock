//! PostgreSQL 14+ backend. Run [`PostgresStore::migrate`] before starting replicas.
use async_trait::async_trait;
use schedlock_core::*;
use sqlx::{
    Acquire, PgConnection, PgPool,
    postgres::{PgConnectOptions, PgListener, PgPoolOptions},
    types::Json,
};
use sqlx::{FromRow, Row as _};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    str::FromStr,
    sync::{Arc, LazyLock, RwLock},
    time::Duration,
};
use tokio::sync::Notify;

pub use sqlx;

/// Raw schema for deployments that manage their own migrations.
pub const SCHEMA: &str = include_str!("../migrations/0001_initial.sql");

#[derive(Clone, Copy)]
enum Notifications {
    Disabled,
    Queue,
    Partition,
}

#[derive(Clone)]
pub struct PostgresStore {
    jitter: Jitter,
    pool: PgPool,
    history: bool,
    notify: Notifications,
    queues: Arc<RwLock<HashMap<String, i64>>>,
}

impl PostgresStore {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            jitter: Jitter::default(),
            history: true,
            notify: Notifications::Disabled,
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

    /// Notify [Self::wakeup] listeners after inserts (including future jobs),
    /// dispatches, and administrative changes that can advance a deadline.
    #[must_use]
    pub fn with_wakeup_notifications(mut self, enabled: bool) -> Self {
        self.notify = if enabled {
            Notifications::Queue
        } else {
            Notifications::Disabled
        };
        self
    }

    /// Publish wakeups only for the destination queue and partition. Pair
    /// this with [Self::partition_wakeup] on statically assigned consumers.
    /// This replaces any previous queue-wide notification setting.
    #[must_use]
    pub fn with_partition_notifications(mut self) -> Self {
        self.notify = Notifications::Partition;
        self
    }

    /// Listen on a single partition across all revisions. To keep LISTEN
    /// off a transaction pool, use a store with a separate session pool here.
    pub fn partition_wakeup(&self, route: &Route) -> Arc<dyn Wakeup> {
        Arc::new(PostgresWakeup::new(
            self.pool.clone(),
            partition_channel(route.queue(), route.partition()),
        ))
    }

    /// Subscribe to PostgreSQL `LISTEN`/`NOTIFY` wakeups for `queue`.
    ///
    /// # Errors
    /// Rejects invalid queue names.
    pub fn wakeup(&self, queue: &str) -> Result<Arc<dyn Wakeup>> {
        let _ = Route::new(queue, 0, 1)?;
        Ok(Arc::new(PostgresWakeup::new(
            self.pool.clone(),
            wakeup_channel(queue),
        )))
    }

    /// Customize pool sizing and lifetime while keeping session timeouts.
    /// Check writer status on connect and after at least one second idle.
    /// A busy connection can encounter a read-only error on its next write.
    pub fn pool_options() -> PgPoolOptions {
        PgPoolOptions::new()
            .acquire_timeout(Duration::from_secs(5))
            .max_lifetime(Duration::from_secs(600))
            .idle_timeout(Duration::from_secs(120))
            // Check idle sessions here. A write error retires a busy demoted session.
            .test_before_acquire(false)
            .before_acquire(|conn, meta| Box::pin(async move {
                if meta.idle_for < Duration::from_secs(1) {
                    return Ok(true);
                }
                sqlx::query_scalar(
                    "SELECT current_setting('transaction_read_only') = 'off' AND NOT pg_is_in_recovery()",
                )
                .fetch_one(conn)
                .await
            }))
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    let read_only: bool = sqlx::query_scalar(
                        "SELECT current_setting('transaction_read_only') = 'on' OR pg_is_in_recovery(),
                                set_config('statement_timeout', '30s', false),
                                set_config('lock_timeout', '5s', false),
                                set_config('idle_in_transaction_session_timeout', '15s', false)",
                    )
                    .fetch_one(conn)
                    .await?;
                    if read_only {
                        return Err(sqlx::Error::Protocol("read-only scheduler endpoint".into()));
                    }
                    Ok(())
                })
            })
    }

    /// Connect with a 5-second pool acquisition timeout and server-side statement,
    /// lock, and idle-in-transaction timeouts (`30s`, `5s`, `15s`).
    ///
    /// # Errors
    /// Returns a store error if the URL is invalid or the connection cannot be established.
    pub async fn connect(url: &str) -> Result<Self> {
        let options = PgConnectOptions::from_str(url).map_err(db_error)?;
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
        let options = PgConnectOptions::from_str(url)
            .map_err(db_error)?
            .ssl_mode(sqlx::postgres::PgSslMode::VerifyFull);
        Self::open(
            options,
            Self::pool_options().max_connections(max_connections.get()),
        )
        .await
    }

    async fn open(options: PgConnectOptions, pool_options: PgPoolOptions) -> Result<Self> {
        let pool = pool_options.connect_with(options).await.map_err(db_error)?;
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
    async fn queue_cap<'e>(
        &self,
        queue: &str,
        conn: impl sqlx::Executor<'e, Database = sqlx::Postgres>,
    ) -> Result<i64> {
        if let Some(&cap) = self.queues.read().unwrap().get(queue) {
            return Ok(cap);
        }
        let declared =
            sqlx::query_scalar::<_, i64>("SELECT max_active FROM schedlock_queues WHERE name=$1")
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

    async fn notify_queue(&self, queue: &str, partition: u16) {
        let channel = match self.notify {
            Notifications::Disabled => return,
            Notifications::Queue => wakeup_channel(queue),
            Notifications::Partition => partition_channel(queue, partition),
        };
        let _ = sqlx::query("SELECT pg_notify($1, '')")
            .bind(channel)
            .execute(&self.pool)
            .await;
    }
}

fn partition_channel(queue: &str, partition: u16) -> String {
    // Keep the full partition number even for 96-byte queue names. A shared
    // prefix can cause a harmless extra poll, never a cross-queue claim.
    let mut channel = format!("schedlock_p{partition}_{queue}");
    channel.truncate(63);
    channel
}

fn wakeup_channel(queue: &str) -> String {
    let mut out = String::from("schedlock_wake_");
    for b in queue.bytes().take(48) {
        if b.is_ascii_alphanumeric() || b == b'_' {
            out.push(b as char);
        } else {
            out.push('_');
        }
    }
    out
}

/// Push [`Wakeup`] backed by PostgreSQL `LISTEN`/`NOTIFY`.
pub struct PostgresWakeup {
    notify: Arc<Notify>,
    cancel: CancellationToken,
}

impl Drop for PostgresWakeup {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

impl PostgresWakeup {
    fn new(pool: PgPool, channel: String) -> Self {
        let notify = Arc::new(Notify::new());
        let cancel = CancellationToken::new();
        let bg_notify = notify.clone();
        let bg_cancel = cancel.clone();
        tokio::spawn(async move {
            // Keep one permit if the scheduler is between waits (e.g. claiming).
            // Also wake any other schedulers sharing this listener.
            let wake = || {
                bg_notify.notify_one();
                bg_notify.notify_waiters();
            };
            let mut backoff = Duration::from_millis(50);
            loop {
                if bg_cancel.is_cancelled() {
                    break;
                }
                if let Ok(mut listener) = PgListener::connect_with(&pool).await
                    && listener.listen(&channel).await.is_ok()
                {
                    backoff = Duration::from_millis(50);
                    wake();
                    loop {
                        tokio::select! {
                            biased;
                            _ = bg_cancel.cancelled() => return,
                            res = listener.try_recv() => match res {
                                // SQLx also returns Ok(None) after reconnecting.
                                Ok(_) => wake(),
                                Err(_) => break,
                            }
                        }
                    }
                }
                tokio::select! {
                    biased;
                    _ = bg_cancel.cancelled() => return,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(5));
            }
        });
        Self { notify, cancel }
    }
}

#[async_trait]
impl Wakeup for PostgresWakeup {
    async fn notified(&self) {
        self.notify.notified().await;
    }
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
    let code = db.code().unwrap_or_default().into_owned();
    let permanent = matches!(
        code.get(..2),
        Some("22" | "23" | "28" | "3D" | "3F" | "42" | "0A")
    );
    SchedError::database(code, !permanent, err)
}

fn is_transient_pg(err: &SchedError) -> bool {
    matches!(err.diagnostic_code(), "40001" | "40P01" | "55P03")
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
            Err(err) if attempt < delays_ms.len() && is_transient_pg(&err) => {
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
            let $conn: &mut PgConnection = &mut session;
            let result: Result<_> = (async $op).await;
            if let Err(err) = &result
                && err.diagnostic_code() == "25006"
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
    .map_err(db_error)?;
    Ok(())
}

#[async_trait]
impl JobStore for PostgresStore {
    async fn idle_delay(&self, workers: &[Worker], fallback: Duration) -> Result<Duration> {
        let Some(first) = workers.first() else {
            return Ok(fallback);
        };
        let route = &first.route;
        let partitions: Vec<i32> = workers
            .iter()
            .map(|w| i32::from(w.route.partition()))
            .collect();
        let sql: &str = if route.revision() == 1 {
            &IDLE_REVISION_ONE
        } else {
            &IDLE_COMPATIBLE
        };
        let mut query = sqlx::query_as::<_, (Option<Timestamp>, Timestamp)>(sql)
            .bind(route.queue())
            .bind(partitions);
        if route.revision() > 1 {
            query = query.bind(i32::from(route.revision()));
        }
        let (next, now) = query.fetch_one(&self.pool).await.map_err(db_error)?;
        Ok(next.map_or(fallback, |at| {
            (at - now).to_std().unwrap_or_default().min(fallback)
        }))
    }

    fn supports_handler_batches(&self) -> bool {
        true
    }

    async fn insert(&self, trigger: Trigger) -> Result<()> {
        let row = Record::pending(trigger)?;
        retry_write!(self, |conn| {
            if row.trigger.priority == Priority::Normal {
                sqlx::query(
                    "INSERT INTO schedlock_triggers
                    (id, definition, state, scheduled_at, available_at) VALUES ($1, $2, 'Pending', $3, $4)",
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
                    (id, definition, state, scheduled_at, available_at, priority) VALUES ($1, $2, 'Pending', $3, $4, $5)",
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
        .await?;
        self.notify_queue("default", 0).await;
        Ok(())
    }

    async fn get(&self, id: Uuid) -> Result<Option<Record>> {
        sqlx::query_as::<_, Row>("SELECT * FROM schedlock_triggers WHERE id = $1")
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

// Keep the literal predicate for the partial revision index, even on generic plans.
static CLAIM_REVISION_ONE: LazyLock<String> = LazyLock::new(|| claim_sql("min_revision=1"));
static CLAIM_COMPATIBLE: LazyLock<String> = LazyLock::new(|| claim_sql("min_revision<=$5"));
static IDLE_REVISION_ONE: LazyLock<String> = LazyLock::new(|| idle_sql("min_revision=1"));
static IDLE_COMPATIBLE: LazyLock<String> = LazyLock::new(|| idle_sql("min_revision<=$3"));

// Probe the leading entry of each priority in the existing partial indexes.
// One statement covers the entire sweep without locking or decoding any jobs.
fn idle_sql(revision: &str) -> String {
    format!(
        "SELECT min(head.due_at), statement_timestamp()
         FROM unnest($2::int[]) AS parts(part)
         CROSS JOIN (VALUES (0),(1),(2),(3)) AS ranks(rank)
         CROSS JOIN LATERAL (
             SELECT due_at FROM schedlock_triggers
             WHERE queue_name=$1 AND partition_id=parts.part AND priority=ranks.rank
               AND {revision} AND due_at IS NOT NULL
             ORDER BY due_at LIMIT 1
         ) AS head"
    )
}

// Each materialized probe locks only the slots left by higher priorities.
// An outer LIMIT alone could lock an entire batch at every priority.
fn claim_sql(revision: &str) -> String {
    let mut remaining = String::from("$3::bigint");
    let mut probes = Vec::new();
    let mut results = Vec::new();
    for rank in 0..4 {
        probes.push(format!(
            "p{rank} AS MATERIALIZED (
                SELECT * FROM schedlock_triggers
                WHERE queue_name=$1 AND partition_id=$2 AND {revision}
                  AND priority={rank} AND due_at<=statement_timestamp()
                  AND (cardinality($4::text[])=0 OR COALESCE(definition->>'handler','')<>ALL($4))
                ORDER BY due_at,id LIMIT ({remaining}) FOR UPDATE SKIP LOCKED
            )"
        ));
        remaining.push_str(&format!(" - (SELECT count(*) FROM p{rank})"));
        results.push(format!(
            "SELECT *, statement_timestamp() AS _now FROM p{rank}"
        ));
    }
    format!(
        "WITH {} {} ORDER BY priority,due_at,id",
        probes.join(", "),
        results.join(" UNION ALL ")
    )
}

impl PostgresStore {
    async fn claim_for_once(
        &self,
        conn: &mut PgConnection,
        worker: &Worker,
        limit: u32,
        ttl: Duration,
    ) -> Result<Vec<(Claim, Option<TraceCarrier>)>> {
        let route = &worker.route;
        let cap = self.queue_cap(route.queue(), &mut *conn).await?;
        if cap > 0 {
            let active: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM schedlock_triggers WHERE queue_name=$1 AND locked_until > statement_timestamp()",
            )
            .bind(route.queue())
            .fetch_one(&mut *conn)
            .await
            .map_err(db_error)?;
            if active >= cap {
                return Ok(Vec::new());
            }
        }
        let mut tx = conn.begin().await.map_err(db_error)?;
        // Limited queues serialize admissions and renewals. No queue mutex
        // is needed for the immutable, unlimited default or cap=0 queues.
        let limit = if cap == 0 {
            limit
        } else {
            sqlx::query("SELECT name FROM schedlock_queues WHERE name=$1 FOR NO KEY UPDATE")
                .bind(route.queue())
                .fetch_one(&mut *tx)
                .await
                .map_err(db_error)?;
            let active: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM schedlock_triggers WHERE queue_name=$1 AND locked_until>statement_timestamp()")
                .bind(route.queue()).fetch_one(&mut *tx).await.map_err(db_error)?;
            i64::from(limit).min((cap - active).max(0)) as u32
        };
        if limit == 0 {
            tx.rollback().await.map_err(db_error)?;
            return Ok(Vec::new());
        }
        if let Some(token) = worker.partition_token() {
            let current: Option<bool> = sqlx::query_scalar(
                "WITH held AS MATERIALIZED (
                    SELECT locked_until FROM schedlock_partitions WHERE queue_name=$1
                    AND partition_id=$2 AND owner=$3 AND lease_token=$4 FOR SHARE
                 ) SELECT locked_until > clock_timestamp() FROM held",
            )
            .bind(route.queue())
            .bind(i32::from(route.partition()))
            .bind(worker.name())
            .bind(token.to_string())
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?;
            if current != Some(true) {
                return Err(SchedError::LeaseLost);
            }
        }
        let query: &str = if route.revision() == 1 {
            &CLAIM_REVISION_ONE
        } else {
            &CLAIM_COMPATIBLE
        };
        let mut probe = sqlx::query(query)
            .bind(route.queue())
            .bind(i32::from(route.partition()))
            .bind(i64::from(limit))
            .bind(worker.excluded_handlers());
        if route.revision() > 1 {
            probe = probe.bind(i32::from(route.revision()));
        }
        let rows = probe.fetch_all(&mut *tx).await.map_err(db_error)?;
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
                    row.trigger.validate_stored()?;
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
                        WHERE id = $1",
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
        conn: &mut PgConnection,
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
        let key = lease.id.to_string();
        if let Update::Renew(ttl) = update {
            validate_claim(Utc::now(), ttl)?;
            // Materialization orders the clock read after the row lock. Only
            // limited queues also lock the queue row before checking expiry.
            let rows = sqlx::query(
                "WITH held AS MATERIALIZED (
                    SELECT queue_name FROM schedlock_triggers
                    WHERE id=$1 AND state='Running' AND lease_id=$2 FOR UPDATE
                 ), capped AS MATERIALIZED (
                    SELECT q.name FROM schedlock_queues q JOIN held ON q.name=held.queue_name
                    WHERE q.max_active>0 FOR NO KEY UPDATE OF q
                 ), checked AS MATERIALIZED (
                    SELECT clock_timestamp() AS at FROM held LEFT JOIN capped ON capped.name=held.queue_name
                 )
                 UPDATE schedlock_triggers t
                 SET locked_until=GREATEST(t.locked_until,checked.at+$3::interval)
                 FROM checked WHERE t.id=$1 AND t.state='Running' AND t.lease_id=$2
                   AND t.locked_until>checked.at")
                .bind(key).bind(lease.token.to_string())
                .bind(sqlx::postgres::types::PgInterval {months:0, days:0, microseconds:ttl.as_micros() as i64})
                .execute(conn).await.map_err(db_error)?.rows_affected();
            return if rows == 1 {
                Ok(())
            } else {
                Err(SchedError::LeaseLost)
            };
        }
        let mut tx = conn.begin().await.map_err(db_error)?;
        let raw = sqlx::query("SELECT * FROM schedlock_triggers WHERE id = $1 FOR UPDATE")
            .bind(key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?
            .ok_or(SchedError::LeaseLost)?;
        let at: Timestamp = sqlx::query_scalar("SELECT clock_timestamp()")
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
        conn: &mut PgConnection,
        leases: &[Lease],
    ) -> Result<Vec<Result<()>>> {
        let ids: Vec<String> = leases.iter().map(|lease| lease.id.to_string()).collect();
        let mut tx = conn.begin().await.map_err(db_error)?;
        let raw_rows = sqlx::query(
            "SELECT id, state, scheduled_at, available_at, resume_at, lease_id, locked_until, retries, last_error FROM schedlock_triggers WHERE id = ANY($1::varchar[]) ORDER BY id FOR UPDATE",
        )
        .bind(&ids)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_error)?;
        if raw_rows.is_empty() {
            tx.rollback().await.map_err(db_error)?;
            return Ok(leases.iter().map(|_| Err(SchedError::LeaseLost)).collect());
        }
        let at: Timestamp = sqlx::query_scalar("SELECT clock_timestamp()")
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

async fn log_event(conn: &mut PgConnection, id: &str, event: &Event) -> Result<()> {
    sqlx::query(
        "INSERT INTO schedlock_history (trigger_id, recorded_at, detail) VALUES ($1, $2, $3)",
    )
    .bind(id)
    .bind(event.at)
    .bind(Json(event))
    .execute(conn)
    .await
    .map_err(db_error)?;
    Ok(())
}

#[async_trait]
impl AdminStore for PostgresStore {
    async fn retention_time(&self) -> Result<Timestamp> {
        sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&self.pool)
            .await
            .map_err(db_error)
    }

    async fn administer(&self, id: Uuid, command: Command) -> Result<()> {
        let destination = retry_write!(self, |conn| {
            self.administer_once(conn, id, command.clone()).await
        })
        .await?;
        if let Some((queue, partition)) = destination {
            self.notify_queue(&queue, partition).await;
        }
        Ok(())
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
            .map_err(db_error)?
        } else {
            sqlx::query_as::<_, (String, String, String, Timestamp)>(
                "SELECT id, state, control, scheduled_at FROM schedlock_triggers
                 WHERE id > $1 ORDER BY id LIMIT $2",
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
            "SELECT seq, detail FROM schedlock_history WHERE trigger_id = $1 AND seq > $2 ORDER BY seq LIMIT $3")
            .bind(id.to_string()).bind(after).bind(i64::from(limit.min(1000)))
            .fetch_all(&self.pool).await.map_err(db_error)?;
        Ok(entries
            .into_iter()
            .map(|(sequence, Json(event))| HistoryEntry { sequence, event })
            .collect())
    }

    async fn purge_completed_before(&self, before: Timestamp) -> Result<u64> {
        retry_write!(self, |conn| {
            Ok(sqlx::query(
                "DELETE FROM schedlock_triggers WHERE id IN (
                    SELECT id FROM schedlock_triggers
                    WHERE state='Completed' AND registration IS NULL AND completed_at < $1
                    ORDER BY completed_at, id LIMIT 1000 FOR UPDATE SKIP LOCKED
                )",
            )
            .bind(before)
            .execute(conn)
            .await
            .map_err(db_error)?
            .rows_affected())
        })
        .await
    }

    async fn prune_history(&self, before: Timestamp) -> Result<u64> {
        retry_write!(self, |conn| {
            Ok(sqlx::query("DELETE FROM schedlock_history WHERE seq IN (SELECT seq FROM schedlock_history WHERE recorded_at < $1 ORDER BY recorded_at, seq LIMIT 1000 FOR UPDATE SKIP LOCKED)")
                .bind(before)
                .execute(conn)
                .await
                .map_err(db_error)?
                .rows_affected())
        })
        .await
    }
}

impl PostgresStore {
    async fn administer_once(
        &self,
        conn: &mut PgConnection,
        id: Uuid,
        command: Command,
    ) -> Result<Option<(String, u16)>> {
        let mut tx = conn.begin().await.map_err(db_error)?;
        let key = id.to_string();
        let raw = sqlx::query("SELECT * FROM schedlock_triggers WHERE id = $1 FOR UPDATE")
            .bind(&key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?
            .ok_or(SchedError::Invalid("unknown trigger"))?;
        let at: Timestamp = sqlx::query_scalar("SELECT clock_timestamp()")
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
                    completed_at=clock_timestamp(), resume_at=NULL WHERE id = $1",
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
                    state = $1, scheduled_at = $2, available_at = $3, resume_at = $4,
                    lease_id = $5, locked_until = $6, retries = $7, last_error = $8,
                    lease_owner = CASE WHEN $5::varchar IS NULL THEN NULL ELSE lease_owner END,
                    completed_at = CASE WHEN $1='Completed' THEN clock_timestamp() END,
                    control = $9, definition = COALESCE($10, definition)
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
            .bind((event.kind == EventKind::Rescheduled).then_some(Json(&row.trigger)))
            .bind(&key)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            event
        };
        if self.history {
            log_event(&mut tx, &key, &event).await?;
        }
        let destination = if !matches!(self.notify, Notifications::Disabled)
            && matches!(
                event.kind,
                EventKind::Resumed | EventKind::Replayed | EventKind::Rescheduled
            ) {
            Some((
                raw.try_get("queue_name").map_err(db_error)?,
                raw.try_get::<i32, _>("partition_id")
                    .map_err(db_error)?
                    .try_into()
                    .map_err(SchedError::store)?,
            ))
        } else {
            None
        };
        tx.commit().await.map_err(db_error)?;
        Ok(destination)
    }
}

// Only called for rows already held FOR UPDATE in this transaction.
async fn write_batch(
    conn: &mut PgConnection,
    changes: &[(LeaseState, Event)],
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
            ids.push(r.id.to_string());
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
        .map_err(db_error)?;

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
            .map_err(db_error)?;
        }
    }
    Ok(())
}

#[async_trait]
impl ClusterStore for PostgresStore {
    async fn queue_stats(&self, route: &Route) -> Result<QueueStats> {
        let (due, dead, expired, oldest, now) =
            sqlx::query_as::<_, (i64, i64, i64, Option<Timestamp>, Timestamp)>(
                "SELECT due.n,
                (SELECT count(*) FROM schedlock_triggers WHERE queue_name=$1 AND partition_id=$2 AND state='DeadLetter'),
                (SELECT count(*) FROM schedlock_triggers WHERE queue_name=$1 AND partition_id=$2 AND locked_until<=statement_timestamp()),
                due.oldest, statement_timestamp()
             FROM (SELECT count(*) AS n, min(due_at) AS oldest FROM schedlock_triggers
                   WHERE queue_name=$1 AND partition_id=$2 AND due_at<=statement_timestamp()) due",
            )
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
        sqlx::query_scalar::<_, String>("SELECT id FROM schedlock_triggers WHERE registration=$1")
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
            "SELECT id,state,control,scheduled_at FROM schedlock_triggers WHERE queue_name=$1 AND partition_id=$2 AND id>$3 AND left(definition->>'handler',128)=$4 ORDER BY id LIMIT $5"
        } else {
            "SELECT id,state,control,scheduled_at FROM schedlock_triggers WHERE queue_name=$1 AND partition_id=$2 AND id>$3 ORDER BY id LIMIT $4"
        };
        let mut query = sqlx::query_as::<_, (String, String, String, Timestamp)>(sql)
            .bind(route.queue())
            .bind(i32::from(route.partition()))
            .bind(after.map(|v| v.to_string()).unwrap_or_default());
        if let Some(name) = handler {
            query = query.bind(name);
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
            sqlx::query("INSERT INTO schedlock_queues(name,max_active) VALUES ($1,$2) ON CONFLICT (name) DO NOTHING")
                .bind(route.queue())
                .bind(i64::from(max_active))
                .execute(&mut *conn)
                .await
                .map_err(db_error)?;

            sqlx::query_scalar("SELECT max_active FROM schedlock_queues WHERE name=$1")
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
            "SELECT id FROM schedlock_triggers WHERE registration=$1",
        )
        .bind(key.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?
        {
            return Uuid::parse_str(&id).map_err(SchedError::store);
        }
        let id = retry_write!(self, |conn| {
            let mut tx = conn.begin().await.map_err(db_error)?;
            sqlx::query("INSERT INTO schedlock_triggers
                 (id,definition,state,scheduled_at,available_at,queue_name,partition_id,min_revision,registration,priority)
                 VALUES ($1,$2,'Pending',$3,$4,$5,$6,$7,$8,$9)
                 ON CONFLICT (registration) WHERE registration IS NOT NULL DO NOTHING")
                .bind(r.trigger.id.to_string()).bind(Json(&r.trigger)).bind(r.scheduled_at).bind(r.available_at)
                .bind(route.queue()).bind(i32::from(route.partition())).bind(i32::from(route.revision()))
                .bind(key.as_str()).bind(r.trigger.priority.rank())
                .execute(&mut *tx).await.map_err(insert_error)?;
            let id: String =
                sqlx::query_scalar("SELECT id FROM schedlock_triggers WHERE registration=$1")
                    .bind(key.as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_error)?
                    .ok_or(SchedError::Duplicate)?;
            tx.commit().await.map_err(db_error)?;
            Uuid::parse_str(&id).map_err(SchedError::store)
        })
        .await?;
        self.notify_queue(route.queue(), route.partition()).await;
        Ok(id)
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
        .await?;
        if !rows.is_empty() {
            self.notify_queue(route.queue(), route.partition()).await;
        }
        Ok(())
    }

    async fn owner(&self, id: Uuid) -> Result<Option<String>> {
        sqlx::query_scalar(
            "SELECT lease_owner FROM schedlock_triggers
            WHERE id=$1 AND locked_until>clock_timestamp() AND lease_owner IS NOT NULL",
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

async fn insert_rows(conn: &mut PgConnection, route: &Route, rows: &[Record]) -> Result<()> {
    for chunk in rows.chunks(512) {
        let mut q = sqlx::QueryBuilder::<sqlx::Postgres>::new(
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
impl OutboxStore for PostgresStore {
    async fn validate_destination(&self, destination: &Route) -> Result<()> {
        self.queue_cap(destination.queue(), &self.pool)
            .await
            .map(|_| ())
    }

    async fn dispatch(&self, lease: Lease, destination: &Route) -> Result<Uuid> {
        let id = retry_write!(self, |conn| {
            let mut tx = conn.begin().await.map_err(db_error)?;
            let key = lease.id.to_string();
            let raw = sqlx::query("SELECT * FROM schedlock_triggers WHERE id=$1 FOR UPDATE")
                .bind(&key)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_error)?
                .ok_or(SchedError::LeaseLost)?;
            let at: Timestamp = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut *tx)
                .await
                .map_err(db_error)?;
            let mut source = Record::try_from(Row::from_row(&raw).map_err(SchedError::store)?)?;
            let delivery = source.pending_delivery()?;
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
        .await?;
        self.notify_queue(destination.queue(), destination.partition())
            .await;
        Ok(id)
    }
}

#[async_trait]
impl PartitionStore for PostgresStore {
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
            sqlx::query("SELECT name FROM schedlock_queues WHERE name=$1 FOR NO KEY UPDATE").bind(queue).fetch_optional(&mut *tx).await.map_err(db_error)?
                .ok_or(SchedError::Invalid("unknown queue"))?;
            let at: Timestamp = sqlx::query_scalar("SELECT clock_timestamp()").fetch_one(&mut *tx).await.map_err(db_error)?;
            validate_claim(at, ttl)?;
            let expiry = at + chrono::TimeDelta::microseconds(ttl_us);
            // The queue mutex serializes rebalances. Shared locks fence
            // releases while allowing claims on other owners' partitions.
            // Only the following DELETE and upsert need exclusive locks.
            let rows = sqlx::query_as::<_, (i32, String, String, Timestamp)>(
                "SELECT partition_id, owner, lease_token, locked_until
                 FROM schedlock_partitions WHERE queue_name=$1 FOR SHARE",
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
                let released_ids: Vec<i32> = released.into_iter().map(i32::from).collect();
                sqlx::query(
                    "DELETE FROM schedlock_partitions WHERE queue_name=$1 AND partition_id = ANY($2::int4[])",
                )
                .bind(queue)
                .bind(&released_ids)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            }
            let mut leases = Vec::with_capacity(held.len());
            if !held.is_empty() {
                let mut part_ids = Vec::with_capacity(held.len());
                let mut tokens = Vec::with_capacity(held.len());
                for (part, token) in held {
                    part_ids.push(i32::from(part));
                    tokens.push(token.to_string());
                    leases.push(PartitionLease {
                        queue: queue.to_owned(),
                        partition: part,
                        token,
                    });
                }
                sqlx::query(
                    "INSERT INTO schedlock_partitions (queue_name, partition_id, owner, lease_token, locked_until)
                     SELECT $1, u.partition_id, $2, u.lease_token, $3
                     FROM UNNEST($4::int4[], $5::varchar[]) AS u(partition_id, lease_token)
                     ON CONFLICT (queue_name, partition_id) DO UPDATE SET
                         owner = excluded.owner,
                         lease_token = excluded.lease_token,
                         locked_until = excluded.locked_until",
                )
                .bind(queue)
                .bind(owner)
                .bind(expiry)
                .bind(&part_ids)
                .bind(&tokens)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            }
            tx.commit().await.map_err(db_error)?;
            Ok(leases)
        })
        .await
    }

    async fn release_partitions(&self, queue: &str, owner: &str) -> Result<()> {
        retry_write!(self, |conn| {
            sqlx::query("DELETE FROM schedlock_partitions WHERE queue_name=$1 AND owner=$2")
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
             WHERE queue_name=$1 AND locked_until > statement_timestamp() ORDER BY owner",
        )
        .bind(queue)
        .fetch_all(&self.pool)
        .await
        .map_err(db_error)
    }
}
