//! Real SQL, independent OS processes, and a durable idempotent consumer.
//! The producer uses a fixed arrival schedule even when processing falls behind.
#![cfg(all(feature = "postgres", feature = "mariadb"))]

use schedlock::{postgres::sqlx, *};
use std::{
    collections::{HashMap, HashSet},
    env,
    io::{Read, Write},
    process::{Child, Command as Process, Stdio},
    sync::Arc,
    time::Duration,
};
use testcontainers::{GenericImage, ImageExt, core::IntoContainerPort, runners::AsyncRunner};
use tokio::{
    task::JoinSet,
    time::{Instant, sleep, sleep_until, timeout},
};

// Let SQLx infer the backend and generate the correct bind placeholders.
macro_rules! with_pool {
    ($db:expr, |$pool:ident| $body:block) => {
        match $db {
            Database::Pg($pool) => $body,
            Database::Maria($pool) => $body,
        }
    };
}

#[path = "capacity/diagnostics.rs"]
mod diagnostics;

#[path = "capacity/ledger.rs"]
mod ledger;

#[cfg(unix)]
#[path = "capacity/pods.rs"]
mod pods;

const REPLICAS: i32 = 4;
const TARGET: usize = 10_000;
const PAYLOAD_BYTES: usize = 1024;
const TICK: Duration = Duration::from_millis(100);

fn high_rate() -> bool {
    env::var("SCHEDLOCK_10K").as_deref() == Ok("1")
}

fn wakeups() -> bool {
    env::var("SCHEDLOCK_WAKEUPS").as_deref() == Ok("1")
}

#[derive(Clone)]
enum Database {
    Pg(sqlx::PgPool),
    Maria(sqlx::MySqlPool),
}

type Effect = (String, i64, i64, i32, i32, String);

impl Database {
    async fn connect(url: &str) -> Self {
        // Keep the total connection budget below 100 including the producer.
        timeout(Duration::from_secs(90), async {
            loop {
                if url.starts_with("postgres:") {
                    if let Ok(pool) = PostgresStore::pool_options()
                        .max_connections(16)
                        .connect(url)
                        .await
                    {
                        break Self::Pg(pool);
                    }
                } else if let Ok(pool) = MariaDbStore::pool_options()
                    .max_connections(16)
                    .connect(url)
                    .await
                {
                    break Self::Maria(pool);
                }
                sleep(TICK).await;
            }
        })
        .await
        .expect("database did not start")
    }

    fn store(&self) -> Arc<dyn ClusterStore> {
        match self {
            Self::Pg(pool) if wakeups() => {
                Arc::new(PostgresStore::new(pool.clone()).with_partition_notifications())
            }
            Self::Pg(pool) => Arc::new(PostgresStore::new(pool.clone())),
            Self::Maria(pool) => Arc::new(MariaDbStore::new(pool.clone())),
        }
    }

    async fn prepare(&self) {
        let ddl = "CREATE TABLE effects (
            id VARCHAR(36) NOT NULL, scheduled_us BIGINT NOT NULL,
            started_us BIGINT NOT NULL, attempts INT NOT NULL, worker INT NOT NULL,
            PRIMARY KEY (id, scheduled_us))";
        match self {
            Self::Pg(pool) => {
                PostgresStore::new(pool.clone()).migrate().await.unwrap();
                sqlx::query(ddl).execute(pool).await.unwrap();
            }
            Self::Maria(pool) => {
                MariaDbStore::new(pool.clone()).migrate().await.unwrap();
                sqlx::query(ddl).execute(pool).await.unwrap();
            }
        }
    }

    async fn effect(&self, job: &Job, worker: i32) -> std::result::Result<(), String> {
        let start = Utc::now().timestamp_micros();
        assert_eq!(job.payload.as_str().unwrap().len(), PAYLOAD_BYTES);
        let id = job.id.to_string();
        let scheduled = job.scheduled_at.timestamp_micros();
        // One ledger row per occurrence. Count repeat deliveries rather than masking them.
        match self {
            Self::Pg(pool) => sqlx::query(
                "INSERT INTO effects VALUES ($1,$2,$3,1,$4)
                 ON CONFLICT (id,scheduled_us) DO UPDATE SET attempts=effects.attempts+1",
            )
            .bind(id)
            .bind(scheduled)
            .bind(start)
            .bind(worker)
            .execute(pool)
            .await
            .map(|_| ()),
            Self::Maria(pool) => sqlx::query(
                "INSERT INTO effects VALUES (?,?,?,1,?)
                 ON DUPLICATE KEY UPDATE attempts=attempts+1",
            )
            .bind(id)
            .bind(scheduled)
            .bind(start)
            .bind(worker)
            .execute(pool)
            .await
            .map(|_| ()),
        }
        .map_err(|e| e.to_string())
    }

    async fn count(&self, query: &'static str) -> i64 {
        match self {
            Self::Pg(pool) => sqlx::query_scalar(query).fetch_one(pool).await.unwrap(),
            Self::Maria(pool) => sqlx::query_scalar(query).fetch_one(pool).await.unwrap(),
        }
    }

    async fn completed(&self) -> i64 {
        self.count("SELECT COUNT(*) FROM schedlock_triggers WHERE state='Completed'")
            .await
    }

    // Once all submissions have committed, one unfinished row is enough to
    // keep waiting. Avoid recounting a growing set of completions every tick.
    async fn draining(&self) -> bool {
        let query = "SELECT 1 FROM schedlock_triggers
            WHERE state IN ('Pending', 'Running', 'Failed', 'DeadLetter') LIMIT 1";
        match self {
            Self::Pg(pool) => sqlx::query(query)
                .fetch_optional(pool)
                .await
                .unwrap()
                .is_some(),
            Self::Maria(pool) => sqlx::query(query)
                .fetch_optional(pool)
                .await
                .unwrap()
                .is_some(),
        }
    }

    async fn effects(&self, start: i64) -> Vec<Effect> {
        let select = "SELECT e.id,e.scheduled_us,e.started_us,e.attempts,e.worker,t.state
            FROM effects e JOIN schedlock_triggers t ON t.id=e.id WHERE e.scheduled_us >= ";
        with_pool!(self, |pool| {
            sqlx::QueryBuilder::new(select)
                .push_bind(start)
                .build_query_as()
                .fetch_all(pool)
                .await
                .unwrap()
        })
    }
}

fn report(line: String) {
    println!("capacity: {line}");
    if let Ok(path) = env::var("GITHUB_STEP_SUMMARY") {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(file, "- {line}").unwrap();
    }
}

async fn worker(url: String, number: i32) {
    let db = Database::connect(&url).await;
    let partition = if high_rate() {
        (number - 1).max(0) as u16
    } else {
        0
    };
    let route = Route::new("default", partition, 1).unwrap();
    let mut scheduler = Scheduler::new(
        diagnostics::worker_store(&db),
        Config {
            concurrency: if high_rate() { 256 } else { 32 },
            poll_interval: if wakeups() {
                Duration::from_secs(5)
            } else {
                Duration::from_millis(5)
            },
            lease_duration: Duration::from_secs(6),
            heartbeat_interval: Duration::from_secs(1),
        },
    )
    .unwrap()
    .with_completion_batching()
    .with_worker(Worker::new(&format!("worker-{number}"), route.clone()).unwrap());
    if wakeups() {
        let Database::Pg(pool) = &db else {
            panic!("wakeups require PostgreSQL");
        };
        let listener = PostgresStore::new(pool.clone()).partition_wakeup(&route);
        scheduler = scheduler.with_wakeup(listener);
    }
    let stop = CancellationToken::new();
    let eof = stop.clone();
    std::thread::spawn(move || {
        let mut byte = [0];
        let _ = std::io::stdin().read(&mut byte);
        eof.cancel();
    });
    let ledger = high_rate().then(|| ledger::Ledger::start(db.clone(), number));
    scheduler.register("persist", move |job| {
        let db = db.clone();
        let ledger = ledger.clone();
        async move {
            match ledger {
                Some(ledger) => ledger.record(&job).await?,
                None => db.effect(&job, number).await?,
            }
            if number == 0 {
                // The coordinator kills this process after the effect commits.
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    });
    let metrics = scheduler.metrics();
    if number > 0 && env::var_os("SCHEDLOCK_WAKEUPS").is_some() {
        // Sample while the killed worker's six-second lease is still active.
        let idle = metrics.clone();
        tokio::spawn(async move {
            let polls = || -> u64 {
                idle.prometheus()
                    .lines()
                    .find_map(|line| line.strip_prefix("schedlock_polls_total "))
                    .unwrap()
                    .parse()
                    .unwrap()
            };
            sleep(Duration::from_secs(1)).await;
            let before = polls();
            sleep(Duration::from_secs(3)).await;
            println!("replica {number}: {} idle polls in 3s", polls() - before);
        });
    }
    scheduler.run(stop).await.unwrap();
    println!("replica {number}: {}", metrics.prometheus());
}

struct Replica(Child);

impl Replica {
    fn start(url: &str, number: i32) -> Self {
        Self(
            Process::new(env::current_exe().unwrap())
                .args(["--ignored", "--exact", "capacity", "--nocapture"])
                .env("SCHEDLOCK_CHILD_URL", url)
                .env("SCHEDLOCK_CHILD_NUMBER", number.to_string())
                .stdin(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    }
}

impl Drop for Replica {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn trigger(at: Timestamp) -> Trigger {
    Trigger::once("persist", at).payload("x".repeat(PAYLOAD_BYTES))
}

async fn crash_drill(db: &Database, url: &str) -> Vec<Replica> {
    let store = db.store();
    let job = trigger(Utc::now() - Duration::from_secs(1));
    let id = job.id;
    store.insert(job).await.unwrap();
    let mut victim = Replica::start(url, 0);
    while db.count("SELECT COUNT(*) FROM effects").await == 0 {
        assert!(victim.0.try_wait().unwrap().is_none());
        sleep(TICK).await;
    }
    assert_eq!(store.get(id).await.unwrap().unwrap().state, State::Running);
    let workers = (1..=REPLICAS).map(|i| Replica::start(url, i)).collect();
    let killed = Instant::now();
    victim.0.kill().unwrap();
    assert!(!victim.0.wait().unwrap().success());
    while db.completed().await != 1 {
        sleep(TICK).await;
    }
    let recovery = killed.elapsed();
    let effects = db.effects(0).await;
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0].3, 2);
    let events = store.history(id, 0, 10).await.unwrap();
    assert_eq!(
        events.iter().map(|e| e.event.kind).collect::<Vec<_>>(),
        [
            EventKind::Claimed,
            EventKind::Reclaimed,
            EventKind::Succeeded
        ]
    );
    report(format!(
        "Worker killed after commit. Recovery {:.3}s, 2 deliveries, 1 effect.",
        recovery.as_secs_f64()
    ));
    workers
}

async fn phase(db: &Database, rate: usize, seconds: usize) {
    let store = db.store();
    let previous = db.completed().await;
    let total = rate * seconds;
    let duration = Duration::from_secs(seconds as u64);
    let clock = Utc::now().timestamp_micros();
    let start = Instant::now();
    let end = start + duration;
    let sampler = diagnostics::sample(db, clock, total, seconds);
    let mut submissions = JoinSet::new();
    let mut expected = HashMap::with_capacity(total);
    let mut accepted = 0_usize;
    let observer = db.clone();
    let cutoff = tokio::spawn(async move {
        sleep_until(end).await;
        let finished = observer.completed().await - previous;
        (finished, end.elapsed())
    });
    let batch_size = if high_rate() { 120 } else { 1 };
    let max_in_flight = if high_rate() { 8 } else { 128 };
    for first in (0..total).step_by(batch_size) {
        let last = (first + batch_size).min(total);
        let offset = ((last - 1) * 1_000_000 / rate) as u64;
        // Preserve every original deadline even when the producer falls behind.
        if batch_size > 1 || offset.is_multiple_of(1000) {
            sleep_until(start + Duration::from_micros(offset)).await;
        }
        while submissions.len() >= max_in_flight {
            accepted += submissions.join_next().await.unwrap().unwrap();
        }
        let mut jobs = Vec::with_capacity(last - first);
        for i in first..last {
            let due = clock + (i * 1_000_000 / rate) as i64;
            let job = trigger(Timestamp::from_timestamp_micros(due).unwrap());
            expected.insert(job.id.to_string(), due);
            jobs.push(job);
        }
        let store = store.clone();
        submissions.spawn(async move {
            let count = jobs.len();
            let submitted = Instant::now();
            if batch_size == 1 {
                store
                    .insert(jobs.pop().unwrap())
                    .await
                    .expect("submission failed");
            } else {
                let partition = ((first / batch_size) % REPLICAS as usize) as u16;
                let route = Route::new("default", partition, 1).unwrap();
                store
                    .insert_batch(&route, jobs)
                    .await
                    .expect("batch submission failed");
            }
            let on_time = Instant::now() <= end;
            diagnostics::record("submit", count, submitted);
            if on_time { count } else { 0 }
        });
    }
    while let Some(ack) = submissions.join_next().await {
        accepted += ack.unwrap();
    }
    let admission_time = start.elapsed();
    let (finished, observation_delay) = cutoff.await.unwrap();
    report(format!(
        "{rate}/s × {seconds}s, accepted by cutoff {accepted}/{total}, completed at cutoff {finished}/{total} (sample lag {}ms), submission time {:.2}s.",
        observation_delay.as_millis(),
        admission_time.as_secs_f64()
    ));
    let mut last = Instant::now();
    while db.draining().await {
        if last.elapsed() >= Duration::from_secs(10) {
            println!("draining {total} jobs offered at {rate}/s");
            assert_eq!(
                db.count("SELECT COUNT(*) FROM schedlock_triggers WHERE state='DeadLetter'")
                    .await,
                0
            );
            last = Instant::now();
        }
        sleep(TICK).await;
    }
    let elapsed = start.elapsed().as_secs_f64();
    if let Some(task) = sampler {
        task.abort();
        if let Err(error) = task.await {
            assert!(error.is_cancelled(), "diagnostics failed: {error}");
        }
    }
    let mut lag = Vec::with_capacity(total);
    let mut workers = HashSet::new();
    for (id, due, started, attempts, worker, state) in db.effects(clock).await {
        assert_eq!(
            expected.remove(&id),
            Some(due),
            "unexpected occurrence {id}"
        );
        if attempts != 1 {
            let history = store.history(Uuid::parse_str(&id).unwrap(), 0, 10).await;
            eprintln!("unexpected delivery count for {id}, worker {worker}, history {history:?}");
        }
        assert_eq!(attempts, 1, "duplicate delivery {id}");
        assert_eq!(state, "Completed");
        workers.insert(worker);
        lag.push(started - due);
    }
    assert!(expected.is_empty(), "{} missing effects", expected.len());
    assert_eq!(workers.len(), REPLICAS as usize);
    lag.sort_unstable();
    let percentile = |p: usize| lag[(total * p).div_ceil(100) - 1] as f64 / 1000.0;
    report(format!(
        "{rate}/s × {seconds}s, {total} distinct effects, {} workers, effective {:.1} jobs/s including drain, drain {:.2}s, due-to-start ms p50={:.1} p95={:.1} p99={:.1}.",
        workers.len(),
        total as f64 / elapsed,
        elapsed - seconds as f64,
        percentile(50),
        percentile(95),
        percentile(99)
    ));
    if high_rate() {
        assert!(
            finished as f64 / (duration + observation_delay).as_secs_f64() >= TARGET as f64,
            "completion rate below target at cutoff"
        );
        assert!(
            total as f64 / elapsed >= TARGET as f64,
            "completion rate below target including drain"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker and a dedicated runner"]
async fn capacity() {
    #[cfg(unix)]
    if let Ok(action) = env::var("POD_ACTION") {
        return pods::run(&action).await;
    }
    if let Ok(url) = env::var("SCHEDLOCK_CHILD_URL") {
        return worker(
            url,
            env::var("SCHEDLOCK_CHILD_NUMBER").unwrap().parse().unwrap(),
        )
        .await;
    }
    let backend = env::var("DB_BACKEND").unwrap();
    let (tag, port, prefix, name) = match backend.as_str() {
        "postgres" => ("16", 5432_u16, "postgres://postgres:test", "postgres"),
        "mariadb" => ("11.4", 3306_u16, "mysql://worker:test", "schedlock"),
        _ => panic!("DB_BACKEND must be postgres or mariadb"),
    };
    let image = GenericImage::new(backend.as_str(), tag).with_exposed_port(port.tcp());
    let container = if backend == "postgres" {
        let image = image.with_env_var("POSTGRES_PASSWORD", "test");
        if high_rate() {
            image.with_cmd([
                "postgres",
                "-c",
                "shared_buffers=512MB",
                "-c",
                "max_wal_size=4GB",
                "-c",
                "checkpoint_timeout=15min",
            ])
        } else {
            image
        }
    } else {
        let image = image
            .with_env_var("MARIADB_ROOT_PASSWORD", "test")
            .with_env_var("MARIADB_DATABASE", name)
            .with_env_var("MARIADB_USER", "worker")
            .with_env_var("MARIADB_PASSWORD", "test");
        if high_rate() {
            image.with_cmd([
                "mariadbd",
                "--innodb-buffer-pool-size=1G",
                "--innodb-log-file-size=1G",
            ])
        } else {
            image
        }
    }
    .start()
    .await
    .unwrap();
    // Docker starts the database outside the producer's inherited CPU set.
    // Pin it before preparation, the crash drill and all measured work.
    if let Ok(cpus) = env::var("SCHEDLOCK_DB_CPUS") {
        let status = Process::new("docker")
            .args(["update", "--cpuset-cpus", &cpus, container.id()])
            .status()
            .unwrap();
        assert!(status.success(), "could not isolate database CPUs");
    }
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(port.tcp()).await.unwrap();
    let url = format!("{prefix}@{host}:{port}/{name}");
    let db = Database::connect(&url).await;
    db.prepare().await;
    let mut workers = timeout(Duration::from_secs(60), crash_drill(&db, &url))
        .await
        .unwrap();
    let phases: &[(usize, usize)] = if high_rate() {
        &[(12_000, 60)]
    } else {
        &[(1_000, 60), (10_000, 5)]
    };
    for &(rate, seconds) in phases {
        timeout(Duration::from_secs(600), phase(&db, rate, seconds))
            .await
            .expect("queue failed to drain");
    }
    for worker in &mut workers {
        drop(worker.0.stdin.take());
    }
    for worker in &mut workers {
        assert!(worker.0.wait().unwrap().success());
    }
    assert_eq!(
        db.completed().await,
        1 + phases
            .iter()
            .map(|(rate, seconds)| (rate * seconds) as i64)
            .sum::<i64>()
    );
    assert_eq!(
        db.count("SELECT COUNT(*) FROM effects WHERE attempts <> 1")
            .await,
        1
    );
}
