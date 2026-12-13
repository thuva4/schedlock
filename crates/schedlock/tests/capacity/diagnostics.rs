//! Opt-in measurements for the sustained benchmark. Each process owns its
//! event file so the parent can report results even if it kills the workers.
use super::*;
use std::{
    fs::{self, File},
    path::PathBuf,
    sync::{Mutex, OnceLock},
};

fn directory() -> Option<&'static PathBuf> {
    static DIRECTORY: OnceLock<Option<PathBuf>> = OnceLock::new();
    DIRECTORY
        .get_or_init(|| {
            let dir = env::var_os("SCHEDLOCK_DIAGNOSTICS")?;
            high_rate().then(|| PathBuf::from(dir))
        })
        .as_ref()
}

/// Record only acknowledged operations. Use a monotonic clock for latency
/// and the shared host clock to align events across the five processes.
pub(super) fn record(operation: &str, jobs: usize, start: Instant) {
    let Some(dir) = directory() else { return };
    if jobs == 0 {
        return;
    }
    let micros = start.elapsed().as_micros();
    let at = Utc::now().timestamp_micros();
    static OUTPUT: OnceLock<Mutex<File>> = OnceLock::new();
    let file = OUTPUT.get_or_init(|| {
        let path = dir.join(format!("batches-{}.csv", std::process::id()));
        let mut file = File::create(path).unwrap();
        writeln!(file, "timestamp_us,operation,jobs,elapsed_us").unwrap();
        Mutex::new(file)
    });
    let line = format!("{at},{operation},{jobs},{micros}\n");
    file.lock().unwrap().write_all(line.as_bytes()).unwrap();
}

pub(super) fn worker_store(db: &Database) -> Arc<dyn JobStore> {
    if directory().is_some() {
        Arc::new(Measured(db.store()))
    } else {
        db.store()
    }
}

struct Measured(Arc<dyn JobStore>);

#[async_trait::async_trait]
impl JobStore for Measured {
    async fn idle_delay(&self, workers: &[Worker], fallback: Duration) -> Result<Duration> {
        self.0.idle_delay(workers, fallback).await
    }

    async fn claim_with_context(
        &self,
        worker: &Worker,
        limit: u32,
        ttl: Duration,
    ) -> Result<Vec<(Claim, Option<TraceCarrier>)>> {
        let start = Instant::now();
        let claims = self.0.claim_with_context(worker, limit, ttl).await?;
        record("claim", claims.len(), start);
        Ok(claims)
    }

    async fn complete_batch(&self, leases: &[Lease]) -> Result<Vec<Result<()>>> {
        let start = Instant::now();
        let outcomes = self.0.complete_batch(leases).await?;
        record(
            "complete",
            outcomes.iter().filter(|r| r.is_ok()).count(),
            start,
        );
        Ok(outcomes)
    }

    fn supports_handler_batches(&self) -> bool {
        self.0.supports_handler_batches()
    }

    async fn insert(&self, trigger: Trigger) -> Result<()> {
        self.0.insert(trigger).await
    }

    async fn get(&self, id: Uuid) -> Result<Option<Record>> {
        self.0.get(id).await
    }

    async fn claim_due_triggers(&self, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        self.0.claim_due_triggers(limit, ttl).await
    }

    async fn update(&self, lease: Lease, update: Update) -> Result<()> {
        self.0.update(lease, update).await
    }
}

// Global counters on a fresh, isolated database. PostgreSQL lock waiters
// are a snapshot, not a cumulative count of individual waits.
async fn database(db: &Database) -> sqlx::Result<String> {
    match db {
        Database::Pg(pool) => {
            let (waiting, io, deadlocks, wal): (i64, i64, i64, i64) = sqlx::query_as(
                "SELECT count(*) FILTER (WHERE wait_event_type IN ('Lock','LWLock')),
                        count(*) FILTER (WHERE wait_event_type='IO'),
                        (SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()),
                        (SELECT wal_bytes::bigint FROM pg_stat_wal)
                 FROM pg_stat_activity WHERE datname=current_database()",
            )
            .fetch_one(pool)
            .await?;
            Ok(format!("{waiting},{io},{deadlocks},{wal},,"))
        }
        Database::Maria(pool) => {
            let rows: Vec<(String, String)> = sqlx::query_as(
                "SELECT LOWER(VARIABLE_NAME), VARIABLE_VALUE FROM information_schema.GLOBAL_STATUS
                 WHERE VARIABLE_NAME IN ('INNODB_ROW_LOCK_CURRENT_WAITS', 'INNODB_DEADLOCKS',
                 'INNODB_OS_LOG_WRITTEN', 'INNODB_ROW_LOCK_WAITS', 'INNODB_ROW_LOCK_TIME')",
            )
            .fetch_all(pool)
            .await?;
            let counters: HashMap<_, _> = rows.into_iter().collect();
            let value = |name: &str| counters.get(name).map_or("", String::as_str);
            Ok(format!(
                "{},,{},{},{},{}",
                value("innodb_row_lock_current_waits"),
                value("innodb_deadlocks"),
                value("innodb_os_log_written"),
                value("innodb_row_lock_waits"),
                value("innodb_row_lock_time")
            ))
        }
    }
}

pub(super) fn sample(
    db: &Database,
    clock: i64,
    total: usize,
    seconds: usize,
) -> Option<tokio::task::JoinHandle<()>> {
    let dir = directory()?;
    let db = db.clone();
    let mut stats = File::create(dir.join("database.csv")).unwrap();
    writeln!(
        stats,
        "timestamp_us,lock_waiters,io_waiters,deadlocks,log_bytes,row_waits,row_wait_ms"
    )
    .unwrap();
    let mut host = File::create(dir.join("host.txt")).unwrap();
    fs::write(
        dir.join("phase.txt"),
        format!("{clock} {total} {seconds}\n"),
    )
    .unwrap();
    Some(tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let at = Utc::now().timestamp_micros();
            // Keep the raw Linux counters. Skip partitions and virtual devices
            // backed by other disks to avoid counting the same I/O twice.
            if let (Ok(cpu), Ok(disks)) = (
                fs::read_to_string("/proc/stat"),
                fs::read_to_string("/proc/diskstats"),
            ) {
                writeln!(host, "{at} {}", cpu.lines().next().unwrap()).unwrap();
                for line in disks.lines() {
                    let Some(device) = line.split_whitespace().nth(2) else {
                        continue;
                    };
                    if !device.starts_with("loop")
                        && !device.starts_with("ram")
                        && let Ok(mut slaves) = fs::read_dir(format!("/sys/block/{device}/slaves"))
                        && slaves.next().is_none()
                    {
                        writeln!(host, "{at} {line}").unwrap();
                    }
                }
            }
            match database(&db).await {
                Ok(row) => writeln!(stats, "{at},{row}").unwrap(),
                Err(err) => eprintln!("Database sample failed: {err}"),
            }
        }
    }))
}
