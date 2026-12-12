//! The same release binary runs as the coordinator and each Kubernetes worker.
use super::*;

impl Database {
    async fn wait_count(&self, query: &'static str, expected: i64) {
        timeout(Duration::from_secs(90), async {
            while self.count(query).await != expected {
                sleep(TICK).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {expected} in {query}"));
    }
}

fn lane() -> Route {
    Route::new("limited", 1, 1).unwrap()
}

async fn replica(db: Database) {
    let pod = env::var("HOSTNAME").unwrap();
    let rev = env::var("REVISION").unwrap().parse::<u16>().unwrap();
    let store = db.store();
    let worker = Worker::new(&pod, Route::new("default", 0, rev).unwrap()).unwrap();
    let id = store
        .register_once(
            &ScheduleKey::new("ci", "startup", "once").unwrap(),
            &Route::default(),
            trigger(Utc::now()),
        )
        .await
        .unwrap();
    // Allocate an integer for the existing effects ledger. Never interpolate pod names.
    let number = i32::from_le_bytes(Uuid::new_v4().as_bytes()[..4].try_into().unwrap());
    with_pool!(&db, |pool| {
        sqlx::QueryBuilder::new("INSERT INTO replicas VALUES (")
            .push_bind(number)
            .push(", ")
            .push_bind(i32::from(rev))
            .push(", ")
            .push_bind(id.to_string())
            .push(", 0)")
            .build()
            .execute(pool)
            .await
            .unwrap();
    });
    let config = Config {
        concurrency: 32,
        poll_interval: Duration::from_millis(20),
        lease_duration: Duration::from_secs(15),
        heartbeat_interval: Duration::from_secs(3),
    };
    let mut main = Scheduler::new(store.clone(), config)
        .unwrap()
        .with_worker(worker)
        .with_completion_batching();
    let mut limited = Scheduler::new(store.clone(), config)
        .unwrap()
        .with_worker(Worker::new(&pod, lane()).unwrap());
    let ledger = db.clone();
    main.register("persist", move |job| {
        let db = ledger.clone();
        async move { db.effect(&job, number).await }
    });
    let ledger = db.clone();
    main.register("interrupt", move |job| {
        let db = ledger.clone();
        async move {
            db.effect(&job, number).await?;
            if db
                .count("SELECT COUNT(*) FROM effects WHERE attempts=2")
                .await
                == 0
            {
                // Hold the first delivery until kubelet kills this container.
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    });
    for scheduler in [&mut main, &mut limited] {
        let (store, pod, db) = (store.clone(), pod.clone(), db.clone());
        scheduler.register("slow", move |job| {
            let (store, pod, db) = (store.clone(), pod.clone(), db.clone());
            async move {
                assert_eq!(
                    store.owner(job.id).await.unwrap().as_deref(),
                    Some(pod.as_str())
                );
                sleep(Duration::from_secs(8)).await;
                db.effect(&job, number).await
            }
        });
    }
    let (a, b) = (main.health(), limited.health());
    let probes = tokio::spawn(async move {
        loop {
            for (path, ok) in [
                ("/tmp/ready", a.is_ready() && b.is_ready()),
                ("/tmp/live", a.is_live() && b.is_live()),
            ] {
                if ok {
                    std::fs::write(path, b"1").unwrap();
                } else {
                    let _ = std::fs::remove_file(path);
                }
            }
            sleep(TICK).await;
        }
    });
    let metrics = main.metrics();
    let (x, y) = tokio::join!(main.run_until_sigterm(), limited.run_until_sigterm());
    probes.abort();
    x.unwrap();
    y.unwrap();
    println!("{}", metrics.prometheus());
    with_pool!(&db, |pool| {
        sqlx::QueryBuilder::new("UPDATE replicas SET drained=1 WHERE worker=")
            .push_bind(number)
            .build()
            .execute(pool)
            .await
            .unwrap();
    });
}

async fn rollout(db: &Database) {
    let store = db.store();
    db.wait_count("SELECT COUNT(*) FROM replicas WHERE revision=1", 3)
        .await;
    db.wait_count(
        "SELECT COUNT(*) FROM schedlock_triggers WHERE state='Completed'",
        1,
    )
    .await;
    assert_eq!(
        db.count("SELECT COUNT(DISTINCT startup) FROM replicas")
            .await,
        1
    );
    let slow = || Trigger::once("slow", Utc::now()).payload("x".repeat(PAYLOAD_BYTES));
    store
        .insert_batch(
            &Route::new("default", 0, 2).unwrap(),
            vec![trigger(Utc::now())],
        )
        .await
        .unwrap();
    store
        .insert_batch(&lane(), (0..4).map(|_| slow()).collect())
        .await
        .unwrap();
    store
        .insert_batch(&Route::default(), (0..96).map(|_| slow()).collect())
        .await
        .unwrap();
    db.wait_count("SELECT COUNT(DISTINCT lease_owner) FROM schedlock_triggers WHERE queue_name='default' AND state='Running'",3).await;
    db.wait_count(
        "SELECT COUNT(*) FROM schedlock_triggers WHERE queue_name='limited' AND state='Running'",
        2,
    )
    .await;
    assert_eq!(
        db.count(
            "SELECT COUNT(*) FROM schedlock_triggers WHERE min_revision=2 AND state='Pending'"
        )
        .await,
        1
    );
    println!("Three active pod owners, two limited leases, revision 2 still waiting");
}

async fn verify_rollout(db: &Database) {
    db.wait_count(
        "SELECT COUNT(*) FROM replicas WHERE revision=1 AND drained=1",
        3,
    )
    .await;
    db.wait_count(
        "SELECT COUNT(*) FROM schedlock_triggers WHERE state='Completed'",
        102,
    )
    .await;
    assert_eq!(
        db.count("SELECT COUNT(DISTINCT startup) FROM replicas")
            .await,
        1
    );
    assert_eq!(
        db.count("SELECT COUNT(*) FROM effects WHERE attempts=1")
            .await,
        102
    );
    assert_eq!(
        db.count("SELECT COUNT(*) FROM schedlock_history").await,
        204
    );
    assert_eq!(db.count("SELECT COUNT(*) FROM effects e JOIN replicas r ON e.worker=r.worker JOIN schedlock_triggers t ON t.id=e.id WHERE t.min_revision>r.revision").await,0);
    println!("All original pods drained on SIGTERM. All 102 effects unique, no reclaimed leases.");
}

async fn interrupt(db: &Database) {
    let store = db.store();
    let trigger = Trigger::once("interrupt", Utc::now()).payload("x".repeat(PAYLOAD_BYTES));
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    db.wait_count("SELECT COUNT(*) FROM effects", 103).await;
    let pod = store.owner(id).await.unwrap().unwrap();
    println!("victim={pod}");
    println!("occurrence={id}");
}

async fn recover(db: &Database) {
    let id = Uuid::parse_str(&env::var("OCCURRENCE").unwrap()).unwrap();
    db.wait_count(
        "SELECT COUNT(*) FROM schedlock_triggers WHERE state='Completed'",
        103,
    )
    .await;
    let events = db.store().history(id, 0, 10).await.unwrap();
    assert_eq!(
        events.iter().map(|e| e.event.kind).collect::<Vec<_>>(),
        [
            EventKind::Claimed,
            EventKind::Reclaimed,
            EventKind::Succeeded
        ]
    );
    let recovered: i64 = with_pool!(db, |pool| {
        sqlx::QueryBuilder::new("SELECT COUNT(*) FROM effects WHERE attempts=2 AND id=")
            .push_bind(id.to_string())
            .build_query_scalar()
            .fetch_one(pool)
            .await
            .unwrap()
    });
    assert_eq!(recovered, 1);
    assert!(db.store().owner(id).await.unwrap().is_none());
    println!("Pod loss: recovered {id}, two deliveries, one effect, one success");
}

async fn load(db: &Database) {
    db.wait_count(
        "SELECT COUNT(*) FROM replicas WHERE revision=2 AND drained=1",
        1,
    )
    .await;
    measure(db, 500, 30).await;
    // Allow measured throughput to exceed the stretch goal.
    measure(db, 1200, 60).await;
}

async fn measure(db: &Database, offered: usize, seconds: usize) {
    let store = db.store();
    let total = offered * seconds;
    let batch_size = offered / 20;
    let before = db.completed().await;
    let clock = Utc::now().timestamp_micros();
    let start = Instant::now();
    let mut expected = HashMap::new();
    let snapshot = db.clone();
    let cutoff = tokio::spawn(async move {
        sleep_until(start + Duration::from_secs(seconds as u64)).await;
        (
            snapshot.completed().await - before,
            start.elapsed().as_secs_f64(),
        )
    });
    for offset in (0..total).step_by(batch_size) {
        let due = Duration::from_micros((offset * 1_000_000 / offered) as u64);
        sleep_until(start + due).await;
        let at = clock + due.as_micros() as i64;
        let jobs = (0..batch_size)
            .map(|_| {
                let t = trigger(Timestamp::from_timestamp_micros(at).unwrap());
                expected.insert(t.id.to_string(), at);
                t
            })
            .collect();
        store.insert_batch(&Route::default(), jobs).await.unwrap();
    }
    let (count, elapsed) = cutoff.await.unwrap();
    db.wait_count(
        "SELECT COUNT(*) FROM schedlock_triggers WHERE state='Completed'",
        before + total as i64,
    )
    .await;
    let total_time = start.elapsed().as_secs_f64();
    let mut workers = HashSet::new();
    let mut delays = Vec::new();
    for (id, due, started, attempts, worker, state) in db.effects(clock).await {
        assert_eq!(expected.remove(&id), Some(due));
        assert_eq!(attempts, 1);
        assert_eq!(state, "Completed");
        delays.push(started - due);
        workers.insert(worker);
    }
    assert_eq!(workers.len(), 2);
    assert!(expected.is_empty());
    delays.sort_unstable();
    let rate = count as f64 / elapsed;
    let effective = total as f64 / total_time;
    println!(
        "Kubernetes: 2 of 3 pods, {offered}/s offered for {seconds}s, {count} completed at {elapsed:.2}s ({rate:.1}/s), {total} unique effects, {effective:.1}/s including drain, p99 start delay {:.1}ms, stretch goal met={}",
        delays[total * 99 / 100 - 1] as f64 / 1000.,
        rate.min(effective) >= 1000.
    );
    if offered > 500 {
        assert!(rate.min(effective) >= 500., "throughput below 500/s");
    }
}

pub(super) async fn run(action: &str) {
    let db = Database::connect(&env::var("DATABASE_URL").unwrap()).await;
    match action {
        "init" => {
            db.prepare(false).await;
            let ddl = "CREATE TABLE replicas(worker INT PRIMARY KEY, revision INT,
                startup VARCHAR(36), drained INT)";
            with_pool!(&db, |pool| {
                sqlx::query(ddl).execute(pool).await.unwrap();
            });
            db.store().declare_queue(&lane(), 2).await.unwrap();
        }
        "worker" => replica(db).await,
        "rollout" => rollout(&db).await,
        "verify" => verify_rollout(&db).await,
        "interrupt" => interrupt(&db).await,
        "recover" => recover(&db).await,
        "load" => load(&db).await,
        _ => panic!("unknown pod action"),
    }
}
