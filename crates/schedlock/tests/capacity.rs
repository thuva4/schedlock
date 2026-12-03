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

#[cfg(unix)]
#[path = "capacity/pods.rs"]
mod pods;

const REPLICAS: i32 = 4;
const PAYLOAD_BYTES: usize = 1024;
const TICK: Duration = Duration::from_millis(100);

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
                    if let Ok(pool) = sqlx::postgres::PgPoolOptions::new()
                        .max_connections(16)
                        .connect(url)
                        .await
                    {
                        break Self::Pg(pool);
                    }
                } else if let Ok(pool) = sqlx::mysql::MySqlPoolOptions::new()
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

    async fn count(&self, query: &str) -> i64 {
        match self {
            Self::Pg(pool) => sqlx::query_scalar(query).fetch_one(pool).await.unwrap(),
            Self::Maria(pool) => sqlx::query_scalar(query).fetch_one(pool).await.unwrap(),
        }
    }

    async fn completed(&self) -> i64 {
        self.count("SELECT COUNT(*) FROM schedlock_triggers WHERE state='Completed'")
            .await
    }

    async fn effects(&self, start: i64) -> Vec<Effect> {
        let select = "SELECT e.id,e.scheduled_us,e.started_us,e.attempts,e.worker,t.state
            FROM effects e JOIN schedlock_triggers t ON t.id=e.id WHERE e.scheduled_us >= ";
        match self {
            Self::Pg(pool) => sqlx::query_as(&format!("{select}$1"))
                .bind(start)
                .fetch_all(pool)
                .await
                .unwrap(),
            Self::Maria(pool) => sqlx::query_as(&format!("{select}?"))
                .bind(start)
                .fetch_all(pool)
                .await
                .unwrap(),
        }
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
    let mut scheduler = Scheduler::new(
        db.store(),
        Config {
            concurrency: 32,
            poll_interval: Duration::from_millis(5),
            lease_duration: Duration::from_secs(6),
            heartbeat_interval: Duration::from_secs(1),
        },
    )
    .unwrap()
    .with_completion_batching()
    .with_worker(Worker::new(&format!("worker-{number}"), Route::default()).unwrap());
    let stop = CancellationToken::new();
    let eof = stop.clone();
    std::thread::spawn(move || {
        let mut byte = [0];
        let _ = std::io::stdin().read(&mut byte);
        eof.cancel();
    });
    scheduler.register("persist", move |job| {
        let db = db.clone();
        async move {
            db.effect(&job, number).await?;
            if number == 0 {
                // The coordinator kills this process after the effect commits.
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    });
    let metrics = scheduler.metrics();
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
    let mut submissions = JoinSet::new();
    let mut expected = HashMap::with_capacity(total);
    let mut accepted = 0;
    let observer = db.clone();
    let cutoff = tokio::spawn(async move {
        sleep_until(end).await;
        let finished = observer.completed().await - previous;
        (finished, end.elapsed())
    });
    for i in 0..total {
        let offset = (i * 1_000_000 / rate) as i64;
        // Pace in 1ms increments. Backpressure cannot silently move a job's due time.
        if offset % 1000 == 0 {
            sleep_until(start + Duration::from_micros(offset as u64)).await;
        }
        while submissions.len() >= 128 {
            let ack = submissions.join_next().await.unwrap().unwrap();
            accepted += usize::from(ack <= end);
        }
        let due = clock + offset;
        let job = trigger(Timestamp::from_timestamp_micros(due).unwrap());
        expected.insert(job.id.to_string(), due);
        let store = store.clone();
        submissions.spawn(async move {
            store.insert(job).await.expect("submission failed");
            Instant::now()
        });
    }
    while let Some(ack) = submissions.join_next().await {
        accepted += usize::from(ack.unwrap() <= end);
    }
    let admission_time = start.elapsed();
    let (finished, observation_delay) = cutoff.await.unwrap();
    report(format!(
        "{rate}/s × {seconds}s, accepted by cutoff {accepted}/{total}, completed at cutoff {finished}/{total} (sample lag {}ms), submission time {:.2}s.",
        observation_delay.as_millis(),
        admission_time.as_secs_f64()
    ));
    let mut last = Instant::now();
    while db.completed().await < previous + total as i64 {
        if last.elapsed() >= Duration::from_secs(10) {
            println!(
                "draining {rate}/s: {} of {total} complete",
                db.completed().await - previous
            );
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
    let mut lag = Vec::with_capacity(total);
    let mut workers = HashSet::new();
    for (id, due, started, attempts, worker, state) in db.effects(clock).await {
        assert_eq!(
            expected.remove(&id),
            Some(due),
            "unexpected occurrence {id}"
        );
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
        image.with_env_var("POSTGRES_PASSWORD", "test")
    } else {
        image
            .with_env_var("MARIADB_ROOT_PASSWORD", "test")
            .with_env_var("MARIADB_DATABASE", name)
            .with_env_var("MARIADB_USER", "worker")
            .with_env_var("MARIADB_PASSWORD", "test")
    }
    .start()
    .await
    .unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(port.tcp()).await.unwrap();
    let url = format!("{prefix}@{host}:{port}/{name}");
    let db = Database::connect(&url).await;
    db.prepare().await;
    let mut workers = timeout(Duration::from_secs(60), crash_drill(&db, &url))
        .await
        .unwrap();
    for (rate, seconds) in [(1_000, 60), (10_000, 5)] {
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
    assert_eq!(db.completed().await, 110_001);
    assert_eq!(
        db.count("SELECT COUNT(*) FROM effects WHERE attempts <> 1")
            .await,
        1
    );
}
