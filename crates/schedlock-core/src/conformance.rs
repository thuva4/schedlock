//! Shared black-box tests for an isolated, empty store.
use crate::*;
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::Barrier,
    task::JoinSet,
    time::{sleep, timeout},
};

/// Race ten independent schedulers and check every handler invocation and persisted result.
///
/// # Panics
/// Panics on a duplicate, a lost execution, a store error or a timeout.
pub async fn clustered_claims(store: Arc<dyn JobStore>) {
    timeout(Duration::from_secs(60), async {
        let mut expected = HashSet::new();
        for i in 0..100 {
            let trigger = Trigger::once("record", Utc::now() - chrono::Duration::hours(1))
                .payload(serde_json::json!({"index": i}));
            expected.insert(trigger.id);
            store.insert(trigger).await.unwrap();
        }
        let calls = Arc::new(Mutex::new(Vec::new()));
        let start = Arc::new(Barrier::new(10));
        let stop = CancellationToken::new();
        let mut workers = JoinSet::new();
        for _ in 0..10 {
            let (start, stop, calls) = (start.clone(), stop.clone(), calls.clone());
            let mut scheduler = Scheduler::new(
                store.clone(),
                Config {
                    concurrency: 2,
                    poll_interval: Duration::from_millis(10),
                    ..Config::default()
                },
            )
            .unwrap();
            scheduler.register("record", move |job| {
                let calls = calls.clone();
                async move {
                    calls.lock().unwrap().push(job.id);
                    assert!(job.payload["index"].as_u64().unwrap() < 100);
                    sleep(Duration::from_millis(5)).await;
                    Ok(())
                }
            });
            workers.spawn(async move {
                start.wait().await;
                scheduler.run(stop).await
            });
        }
        while calls.lock().unwrap().len() < 100 {
            sleep(Duration::from_millis(10)).await;
        }
        stop.cancel();
        while let Some(result) = workers.join_next().await {
            result.unwrap().unwrap();
        }
        let actual = calls.lock().unwrap().clone();
        assert_eq!(actual.len(), 100, "total executions");
        assert_eq!(actual.into_iter().collect::<HashSet<_>>(), expected);
        for id in expected {
            assert_eq!(
                store.get(id).await.unwrap().unwrap().state,
                State::Completed
            );
        }
    })
    .await
    .expect("cluster did not drain in 60 seconds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_cluster() {
    clustered_claims(Arc::new(MemoryStore::default())).await;
}

/// Verify recovery, fencing, retries, duplicate insertion and terminal states.
///
/// # Panics
/// Panics on a store error or contract violation. Requires no other active triggers.
pub async fn recovery(store: Arc<dyn JobStore>) {
    let mut trigger = Trigger::once("recover", Utc::now() - chrono::Duration::hours(1));
    trigger.retry.max_retries = 1;
    trigger.retry.base = Duration::from_millis(50);
    let id = trigger.id;
    store.insert(trigger.clone()).await.unwrap();
    assert!(matches!(
        store.insert(trigger).await,
        Err(SchedError::Duplicate)
    ));

    let ttl = Duration::from_secs(15);
    let first = store
        .claim_due_triggers(1, Duration::from_millis(100))
        .await
        .unwrap()
        .pop()
        .unwrap();
    sleep(Duration::from_millis(180)).await;
    assert!(matches!(
        store.complete_trigger(first.lease).await,
        Err(SchedError::LeaseLost)
    ));
    let second = store
        .claim_due_triggers(1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_ne!(first.lease, second.lease);
    assert_eq!(first.job.scheduled_at, second.job.scheduled_at);
    assert!(matches!(
        store.extend_lease(first.lease, ttl).await,
        Err(SchedError::LeaseLost)
    ));
    assert!(matches!(
        store.fail_trigger(first.lease, "late".into()).await,
        Err(SchedError::LeaseLost)
    ));
    store.extend_lease(second.lease, ttl * 2).await.unwrap();
    assert!(store.claim_due_triggers(1, ttl).await.unwrap().is_empty());
    store
        .fail_trigger(second.lease, "again".into())
        .await
        .unwrap();
    let failed = store.get(id).await.unwrap().unwrap();
    assert_eq!(failed.state, State::Failed);
    assert_eq!(failed.retries, 1);
    assert_eq!(failed.last_error.as_deref(), Some("again"));
    sleep(Duration::from_millis(100)).await;
    let retry = store
        .claim_due_triggers(1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(retry.job.scheduled_at, first.job.scheduled_at);
    assert_eq!(retry.job.retries, 1);
    store
        .fail_trigger(retry.lease, "final".into())
        .await
        .unwrap();
    let dead = store.get(id).await.unwrap().unwrap();
    assert_eq!(dead.state, State::DeadLetter);
    assert_eq!(dead.last_error.as_deref(), Some("final"));
    assert!(dead.lease_id.is_none() && dead.locked_until.is_none());
    assert!(store.claim_due_triggers(1, ttl).await.unwrap().is_empty());
}

/// Verify that shutdown keeps renewing an in-flight lease and stops polling.
///
/// # Panics
/// Panics on premature exit, duplicate ownership or a timeout.
pub async fn drain(store: Arc<dyn JobStore>) {
    timeout(Duration::from_secs(15), async {
        let config = Config {
            concurrency: 1,
            poll_interval: Duration::from_millis(20),
            lease_duration: Duration::from_secs(2),
            heartbeat_interval: Duration::from_millis(200),
        };
        let mut scheduler = Scheduler::new(store.clone(), config).unwrap();
        let stop = CancellationToken::new();
        let gate = Arc::new(Barrier::new(2));
        let wait = gate.clone();
        scheduler.register("slow", move |_| {
            let wait = wait.clone();
            async move {
                wait.wait().await;
                wait.wait().await;
                Ok(())
            }
        });
        let due = Utc::now() - chrono::Duration::hours(1);
        let first = Trigger::once("slow", due);
        let id = first.id;
        store.insert(first).await.unwrap();
        let runner = tokio::spawn(scheduler.run(stop.clone()));
        gate.wait().await;
        stop.cancel();
        sleep(Duration::from_millis(2300)).await;
        assert!(!runner.is_finished());
        assert!(
            store
                .claim_due_triggers(1, config.lease_duration)
                .await
                .unwrap()
                .is_empty()
        );
        let second = Trigger::once("slow", due);
        let pending = second.id;
        store.insert(second).await.unwrap();
        gate.wait().await;
        runner.await.unwrap().unwrap();
        assert_eq!(
            store.get(id).await.unwrap().unwrap().state,
            State::Completed
        );
        assert_eq!(
            store.get(pending).await.unwrap().unwrap().state,
            State::Pending
        );
    })
    .await
    .expect("shutdown timed out");
}

#[tokio::test]
async fn memory_recovery() {
    recovery(Arc::new(MemoryStore::default())).await;
}

#[tokio::test]
async fn memory_drain() {
    drain(Arc::new(MemoryStore::default())).await;
}

/// Exercise durable successors, including advancement without a handler call.
///
/// # Panics
/// Panics if the backend loses alignment or claims a skipped occurrence.
pub async fn recurrence(store: Arc<dyn JobStore>) {
    let at = Timestamp::from_timestamp(Utc::now().timestamp() - 3600, 123_456_000).unwrap();
    let period = Duration::from_secs(86400);
    let ttl = Duration::from_secs(15);
    for policy in [
        MisfirePolicy::SkipMissed,
        MisfirePolicy::CatchUpAll,
        MisfirePolicy::FireOnceNow,
    ] {
        let mut t = Trigger::interval("tick", at, period);
        t.misfire = policy;
        let id = t.id;
        store.insert(t).await.unwrap();
        let mut claims = store.claim_due_triggers(1, ttl).await.unwrap();
        if policy == MisfirePolicy::SkipMissed {
            assert!(claims.is_empty());
        } else {
            let claim = claims.pop().unwrap();
            assert_eq!(claim.job.scheduled_at, at);
            store.complete_trigger(claim.lease).await.unwrap();
        }
        let row = store.get(id).await.unwrap().unwrap();
        assert_eq!(row.state, State::Pending);
        assert_eq!(row.scheduled_at, at + period);
    }
    let mut cron = Trigger::cron(
        "audit",
        "0 0 0 1 1 ? 2020",
        "2019-01-01T00:00:00Z".parse().unwrap(),
    );
    cron.misfire = MisfirePolicy::CatchUpAll;
    let id = cron.id;
    store.insert(cron).await.unwrap();
    let claim = store
        .claim_due_triggers(1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claim.job.id, id);
    store.complete_trigger(claim.lease).await.unwrap();
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
}

#[tokio::test]
async fn memory_recurrence() {
    recurrence(Arc::new(MemoryStore::default())).await;
}

/// Check atomic administration, replay, fencing, history and retention on an idle store.
///
/// # Panics
/// Panics on unexpected state or execution order.
pub async fn administration(store: Arc<dyn AdminStore>) {
    let due = Utc::now() - chrono::Duration::minutes(1);
    let ttl = Duration::from_secs(20);
    let trigger = Trigger::once("admin", due);
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    store.administer(id, Command::Pause).await.unwrap();
    assert!(store.administer(id, Command::Pause).await.is_err());
    store
        .administer(
            id,
            Command::Reschedule(Schedule::Interval {
                first: due,
                every: Duration::from_secs(3600),
            }),
        )
        .await
        .unwrap();
    assert!(store.claim_due_triggers(1, ttl).await.unwrap().is_empty());
    let all = store.list(None, None, 1000).await.unwrap();
    assert_eq!(
        all.iter().find(|r| r.id == id).unwrap().control,
        Control::Paused
    );
    assert!(
        store
            .list(None, Some(id), 10)
            .await
            .unwrap()
            .iter()
            .all(|r| r.id > id)
    );
    store.administer(id, Command::Resume).await.unwrap();
    let claim = store
        .claim_due_triggers(1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(store.administer(id, Command::Pause).await.is_err());
    store
        .fail_trigger(claim.lease, "failure".into())
        .await
        .unwrap();
    assert!(
        store
            .dead_letters(None, 100)
            .await
            .unwrap()
            .iter()
            .any(|r| r.id == id)
    );
    store.administer(id, Command::Replay).await.unwrap();
    let replay = store
        .claim_due_triggers(1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claim.job.scheduled_at, replay.job.scheduled_at);
    assert_ne!(claim.lease.token, replay.lease.token);
    store.complete_trigger(replay.lease).await.unwrap();
    let next = store.get(id).await.unwrap().unwrap();
    assert_eq!(
        next.scheduled_at,
        claim.job.scheduled_at + chrono::Duration::hours(1)
    );
    store.administer(id, Command::Cancel).await.unwrap();
    let history = store.history(id, 0, 100).await.unwrap();
    use EventKind::*;
    assert_eq!(
        history
            .iter()
            .map(|entry| entry.event.kind)
            .collect::<Vec<_>>(),
        [
            Paused,
            Rescheduled,
            Resumed,
            Claimed,
            DeadLetter,
            Replayed,
            Claimed,
            Succeeded,
            Cancelled
        ]
    );
    assert_eq!(
        store.history(id, history[0].sequence, 1).await.unwrap()[0]
            .event
            .kind,
        Rescheduled
    );
    for cancel in [false, true] {
        let t = Trigger::once("cancel", due);
        let id = t.id;
        store.insert(t).await.unwrap();
        let claim = store
            .claim_due_triggers(1, ttl)
            .await
            .unwrap()
            .pop()
            .unwrap();
        if cancel {
            store.administer(id, Command::Cancel).await.unwrap();
            assert!(matches!(
                store.complete_trigger(claim.lease).await,
                Err(SchedError::LeaseLost)
            ));
        } else {
            store
                .fail_trigger(claim.lease, "discard".into())
                .await
                .unwrap();
            store.administer(id, Command::Discard).await.unwrap();
            assert!(store.administer(id, Command::Replay).await.is_err());
        }
        assert_eq!(
            store.get(id).await.unwrap().unwrap().state,
            State::Completed
        );
    }
    let cutoff = Utc::now() + chrono::Duration::hours(1);
    let mut removed = 0;
    loop {
        let batch = store.prune_history(cutoff).await.unwrap();
        assert!(batch <= 1000);
        if batch == 0 {
            break;
        }
        removed += batch;
    }
    assert!(removed >= 9);
    assert!(store.history(id, 0, 100).await.unwrap().is_empty());
}

#[tokio::test]
async fn memory_admin() {
    administration(Arc::new(MemoryStore::default())).await;
}

/// Continuously feed four schedulers in bounded waves. Check every execution
/// and final state and report end-to-end latency to handler entry.
///
/// # Panics
/// Panics on duplicate, missing or uncommitted work, or on a stalled queue.
pub async fn sustained_load(store: Arc<dyn JobStore>, duration: Duration) {
    use std::time::Instant;
    let stop = CancellationToken::new();
    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
    let mut runners = JoinSet::new();
    for _ in 0..4 {
        let mut runner = Scheduler::new(
            store.clone(),
            Config {
                poll_interval: Duration::from_millis(10),
                ..Config::default()
            },
        )
        .unwrap();
        let send = send.clone();
        runner.register("load", move |job| {
            send.send((job.id, Instant::now())).unwrap();
            async { Ok(()) }
        });
        runners.spawn(runner.run(stop.clone()));
    }
    drop(send);
    let mut samples = Vec::new();
    let start = Instant::now();
    loop {
        timeout(Duration::from_secs(60), async {
            let mut pending = std::collections::HashMap::new();
            for _ in 0..64 {
                let trigger = Trigger::once("load", Utc::now() - chrono::Duration::seconds(1));
                pending.insert(trigger.id, Instant::now());
                store.insert(trigger).await.unwrap();
            }
            let mut completed = Vec::new();
            while !pending.is_empty() {
                let (id, at) = receive.recv().await.unwrap();
                let sent = pending.remove(&id).expect("duplicate or unrelated job");
                samples.push((at - sent).as_micros());
                completed.push(id);
            }
            for id in completed {
                while store.get(id).await.unwrap().unwrap().state != State::Completed {
                    sleep(Duration::from_millis(5)).await;
                }
            }
        })
        .await
        .expect("load wave stalled");
        if start.elapsed() >= duration {
            break;
        }
    }
    stop.cancel();
    while let Some(run) = runners.join_next().await {
        run.unwrap().unwrap();
    }
    assert!(receive.recv().await.is_none(), "unexpected extra execution");
    let elapsed = start.elapsed().as_secs_f64();
    samples.sort_unstable();
    let percentile = |p: usize| samples[(samples.len() - 1) * p / 100];
    println!(
        "schedlock load: {} jobs in {:.2}s, {:.1} jobs/s, submit-to-start us p50={} p95={} p99={}",
        samples.len(),
        elapsed,
        samples.len() as f64 / elapsed,
        percentile(50),
        percentile(95),
        percentile(99)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "sustained benchmark"]
async fn memory_load() {
    sustained_load(Arc::new(MemoryStore::default()), Duration::from_secs(30)).await;
}

/// Exercise the cluster contract with competing claimants and mixed revisions.
/// # Panics
/// Panics on a registration, routing, ownership or concurrency violation.
pub async fn routing(store: Arc<dyn ClusterStore>) {
    let route = Route::new("reports", 0, 1).unwrap();
    let next = Route::new("reports", 0, 2).unwrap();
    let other = Route::new("reports", 1, 1).unwrap();
    let key = ScheduleKey::new("tenant", "report", "daily").unwrap();
    let due = Utc::now() - chrono::Duration::seconds(5);
    let mut registrations = JoinSet::new();
    for _ in 0..8 {
        let (store, route, key) = (store.clone(), next.clone(), key.clone());
        registrations.spawn(async move {
            store.declare_queue(&route, 2).await.unwrap();
            store
                .register_once(&key, &route, Trigger::once("report", due))
                .await
                .unwrap()
        });
    }
    let id = registrations.join_next().await.unwrap().unwrap();
    while let Some(result) = registrations.join_next().await {
        assert_eq!(result.unwrap(), id);
    }
    assert!(store.declare_queue(&route, 3).await.is_err());
    let ttl = Duration::from_secs(30);
    for target in [&route, &other, &Route::default()] {
        let worker = Worker::new("old", target.clone()).unwrap();
        assert!(store.claim_for(&worker, 8, ttl).await.unwrap().is_empty());
    }
    let new = Worker::new("new", next.clone()).unwrap();
    let lease = store
        .claim_for(&new, 8, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap()
        .lease;
    assert_eq!(lease.id, id);
    store.extend_lease(lease, ttl).await.unwrap();
    assert_eq!(store.owner(id).await.unwrap().as_deref(), Some("new"));
    let trigger = Trigger::once("second", due);
    let duplicate = trigger.id;
    assert!(matches!(
        store
            .insert_batch(&route, vec![trigger.clone(), trigger])
            .await,
        Err(SchedError::Duplicate)
    ));
    assert!(store.get(duplicate).await.unwrap().is_none());
    for partition in [&route, &other] {
        store
            .insert_batch(
                partition,
                (0..4).map(|_| Trigger::once("report", due)).collect(),
            )
            .await
            .unwrap();
    }
    let mut race = JoinSet::new();
    for i in 0..8 {
        let store = store.clone();
        let w = Worker::new(
            &format!("pod-{i}"),
            if i % 2 == 0 {
                route.clone()
            } else {
                other.clone()
            },
        )
        .unwrap();
        race.spawn(async move { store.claim_for(&w, 10, ttl).await.unwrap() });
    }
    let mut won = Vec::new();
    while let Some(result) = race.join_next().await {
        won.extend(result.unwrap());
    }
    assert_eq!(won.len(), 1);
    let second = won.pop().unwrap().lease;
    let stale = Lease {
        token: Uuid::new_v4(),
        ..lease
    };
    let results = store
        .complete_batch(&[stale, lease, second, second])
        .await
        .unwrap();
    assert!(matches!(
        results.as_slice(),
        [
            Err(SchedError::LeaseLost),
            Ok(()),
            Ok(()),
            Err(SchedError::LeaseLost)
        ]
    ));
    assert!(store.owner(id).await.unwrap().is_none());
    assert_eq!(
        store
            .register_once(&key, &next, Trigger::once("report", due))
            .await
            .unwrap(),
        id
    );
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
    let mut remaining = 0;
    for target in [route, other] {
        let w = Worker::new("drain", target).unwrap();
        loop {
            let batch = store.claim_for(&w, 10, ttl).await.unwrap();
            if batch.is_empty() {
                break;
            }
            assert!(batch.len() <= 2);
            remaining += batch.len();
            for claim in batch {
                store
                    .administer(claim.lease.id, Command::Cancel)
                    .await
                    .unwrap();
                assert!(store.owner(claim.lease.id).await.unwrap().is_none());
            }
        }
    }
    assert_eq!(remaining, 7);
}

/// Verify transactional handoff and publication after a failed enqueue.
/// # Panics
/// Panics on a lost event, partial handoff or duplicate delivery.
pub async fn outbox(store: Arc<dyn OutboxStore>) {
    let source = Route::new("source", 0, 1).unwrap();
    let target = Route::new("outbox", 0, 1).unwrap();
    store.declare_queue(&source, 0).await.unwrap();
    let producer = Worker::new("dispatcher", source.clone()).unwrap();
    let publisher = Worker::new("publisher", target.clone()).unwrap();
    let payload = Trigger::once("publish", Utc::now() - Duration::from_secs(1)).payload("hello");
    let id = payload.id;
    store.insert_batch(&source, vec![payload]).await.unwrap();
    let dispatcher = Scheduler::dispatcher(store.clone(), Config::default(), target.clone())
        .unwrap()
        .with_worker(producer.clone());
    let rejected = timeout(
        Duration::from_secs(5),
        dispatcher.run(CancellationToken::new()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(!rejected.is_retryable());
    assert_eq!(store.get(id).await.unwrap().unwrap().state, State::Pending);
    let lease = store
        .claim_for(&producer, 1, Duration::from_secs(30))
        .await
        .unwrap()
        .pop()
        .unwrap()
        .lease;
    assert!(
        !store
            .dispatch(lease, &target)
            .await
            .unwrap_err()
            .is_retryable()
    );
    assert_eq!(store.get(id).await.unwrap().unwrap().state, State::Running);
    store.declare_queue(&target, 0).await.unwrap();
    let message = store.dispatch(lease, &target).await.unwrap();
    assert!(matches!(
        store.dispatch(lease, &target).await,
        Err(SchedError::LeaseLost)
    ));
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
    let second = Trigger::once("publish", Utc::now() - Duration::from_secs(1)).payload("world");
    let second_id = second.id;
    store.insert_batch(&source, vec![second]).await.unwrap();
    let scheduler = Scheduler::dispatcher(store.clone(), Config::default(), target)
        .unwrap()
        .with_worker(producer);
    let stop = CancellationToken::new();
    let runner = tokio::spawn(scheduler.run(stop.clone()));
    timeout(Duration::from_secs(10), async {
        while store.get(second_id).await.unwrap().unwrap().state != State::Completed {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    runner.await.unwrap().unwrap();
    let deliveries = store
        .claim_for(&publisher, 10, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(deliveries.len(), 2);
    let mut seen = HashSet::new();
    for claim in deliveries {
        let original = if claim.job.id == message {
            id
        } else {
            second_id
        };
        assert_eq!(claim.job.payload["trigger_id"], original.to_string());
        assert_eq!(
            claim.job.payload["payload"],
            if original == id { "hello" } else { "world" }
        );
        assert!(seen.insert(original));
        store.complete_trigger(claim.lease).await.unwrap();
    }
}

/// Check typed errors through a real scheduler and the backend's durable history.
/// # Panics
/// Panics on a permanent retry, missing transient retry or timeout.
pub async fn handler_errors(store: Arc<dyn ClusterStore>) {
    let route = Route::new("typed", 0, 1).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    let policy = RetryPolicy::exponential(Duration::from_millis(10), Duration::from_secs(1))
        .with_max_retries(3);
    let bad = Trigger::once("invalid", Utc::now()).with_retry(policy.clone());
    let retry = Trigger::once("retry", Utc::now()).with_retry(policy);
    let (bad_id, good_id) = (bad.id, retry.id);
    store.insert_batch(&route, vec![bad, retry]).await.unwrap();
    let mut scheduler = Scheduler::builder(store.clone())
        .concurrency(2)
        .build()
        .unwrap()
        .with_worker(Worker::new("typed-worker", route).unwrap());
    scheduler.register_with_context("invalid", |_| async {
        Err(JobError::Permanent("invalid input".into()))
    });
    scheduler.register_with_context("retry", |ctx| async move {
        if ctx.job.retries == 0 {
            Err(std::io::Error::other("unavailable"))?;
        }
        Ok(())
    });
    let stop = CancellationToken::new();
    let runner = tokio::spawn(scheduler.run(stop.clone()));
    timeout(Duration::from_secs(15), async {
        while store.get(bad_id).await.unwrap().unwrap().state != State::DeadLetter
            || store.get(good_id).await.unwrap().unwrap().state != State::Completed
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    runner.await.unwrap().unwrap();
    let row = store.get(bad_id).await.unwrap().unwrap();
    assert_eq!(row.retries, 0);
    assert_eq!(row.last_error.as_deref(), Some("invalid input"));
    for (id, expected) in [
        (bad_id, vec![EventKind::Claimed, EventKind::DeadLetter]),
        (
            good_id,
            vec![
                EventKind::Claimed,
                EventKind::Retry,
                EventKind::Claimed,
                EventKind::Succeeded,
            ],
        ),
    ] {
        assert_eq!(
            store
                .history(id, 0, 10)
                .await
                .unwrap()
                .iter()
                .map(|h| h.event.kind)
                .collect::<Vec<_>>(),
            expected
        );
    }
    store.administer(bad_id, Command::Discard).await.unwrap();
}

/// Verify retention on an isolated database, including a batch over the purge limit.
/// # Panics
/// Panics on premature deletion, lost history or an unbounded purge.
pub async fn retention(store: Arc<dyn ClusterStore>) {
    let cutoff = Utc::now() + chrono::Duration::hours(1);
    while store.purge_completed_before(cutoff).await.unwrap() > 0 {}
    let route = Route::new("retention", 0, 1).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    let worker = Worker::new("retention-worker", route.clone()).unwrap();
    let ttl = Duration::from_secs(60);
    let old = Utc::now() - chrono::Duration::days(30);
    let trigger = || Trigger::once("expire", old);
    let key = ScheduleKey::new("ci", "retain", "singleton").unwrap();
    let fixed = store.register_once(&key, &route, trigger()).await.unwrap();
    assert_eq!(store.get_by_key(&key).await.unwrap(), Some(fixed));
    let registered = store
        .claim_for(&worker, 1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    store.complete_trigger(registered.lease).await.unwrap();
    let items: Vec<_> = (0..1003).map(|_| trigger()).collect();
    store.insert_batch(&route, items).await.unwrap();
    let mut claims = store.claim_for(&worker, 512, ttl).await.unwrap();
    let leased = claims.pop().unwrap().lease;
    let dead = claims.pop().unwrap().lease;
    store.fail_trigger(dead, "bad".into()).await.unwrap();
    let sample = claims[0].job.id;
    for _ in 0..2 {
        let leases: Vec<_> = claims.iter().map(|c| c.lease).collect();
        assert!(
            store
                .complete_batch(&leases)
                .await
                .unwrap()
                .iter()
                .all(Result::is_ok)
        );
        claims = store.claim_for(&worker, 512, ttl).await.unwrap();
    }
    assert!(claims.is_empty());
    assert_eq!(
        store
            .purge_completed_before(old + chrono::Duration::days(1))
            .await
            .unwrap(),
        0
    );
    assert_eq!(store.purge_completed_before(cutoff).await.unwrap(), 1000);
    assert_eq!(store.purge_completed_before(cutoff).await.unwrap(), 1);
    assert!(store.get(sample).await.unwrap().is_none());
    assert_eq!(store.history(sample, 0, 10).await.unwrap().len(), 2);
    assert_eq!(
        store.get(leased.id).await.unwrap().unwrap().state,
        State::Running
    );
    assert_eq!(
        store.get(dead.id).await.unwrap().unwrap().state,
        State::DeadLetter
    );
    assert_eq!(
        store.register_once(&key, &route, trigger()).await.unwrap(),
        fixed
    );
    assert_eq!(
        store.get(fixed).await.unwrap().unwrap().state,
        State::Completed
    );
    store.administer(dead.id, Command::Discard).await.unwrap();
    store.administer(leased.id, Command::Cancel).await.unwrap();
    assert_eq!(store.purge_completed_before(cutoff).await.unwrap(), 2);
}

/// Verify priority claim ordering and dynamic partition acquisition, rebalancing, and release.
///
/// # Panics
/// Panics on out-of-order priority claims or overlapping/missing partition leases.
pub async fn partitions_and_priority(store: Arc<dyn PartitionStore>) {
    let route = Route::new("prio", 0, 1).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    let due = Utc::now() - chrono::Duration::seconds(10);
    let low = Trigger::once("prio", due).with_priority(Priority::Low);
    let normal = Trigger::once("prio", due).with_priority(Priority::Normal);
    let high = Trigger::once("prio", due).with_priority(Priority::High);
    let critical = Trigger::once("prio", due).with_priority(Priority::Critical);
    let expected = [critical.id, high.id, normal.id, low.id];
    store
        .insert_batch(&route, vec![low, normal, high, critical])
        .await
        .unwrap();
    let stats = store.queue_stats(&route).await.unwrap();
    assert_eq!(stats.due, 4);
    assert_eq!(stats.dead_letters, 0);
    assert!(stats.oldest_due_age >= Duration::from_secs(5));
    assert!(stats.prometheus().contains("schedlock_expired_leases"));
    let page = store
        .list_queue(&route, Some("prio"), None, 2)
        .await
        .unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(
        store
            .list_queue(&route, None, Some(page[1].id), 100)
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(
        store
            .list_queue(&route, Some("wrong"), None, 2)
            .await
            .unwrap()
            .is_empty()
    );
    let worker = Worker::new("prio-worker", route.clone()).unwrap();
    let ttl = Duration::from_secs(30);
    for expected_id in expected {
        let claim = store
            .claim_for(&worker, 1, ttl)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(claim.job.id, expected_id);
        store.complete_trigger(claim.lease).await.unwrap();
    }

    let a1 = store
        .acquire_partitions("prio", "pod-a", 4, 4, ttl)
        .await
        .unwrap();
    assert_eq!(
        a1.iter().map(|l| l.partition).collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
    assert_eq!(
        store.active_partition_owners("prio").await.unwrap(),
        vec!["pod-a".to_string()]
    );
    let b1 = store
        .acquire_partitions("prio", "pod-b", 4, 4, ttl)
        .await
        .unwrap();
    let a2 = store
        .acquire_partitions("prio", "pod-a", 4, 4, ttl)
        .await
        .unwrap();
    assert_eq!(a2.len(), 2);
    assert_eq!(b1.len(), 2);
    let mut union: Vec<u16> = a2.iter().chain(b1.iter()).map(|l| l.partition).collect();
    union.sort_unstable();
    assert_eq!(union, vec![0, 1, 2, 3]);

    let held = &b1[0];
    let assigned = Worker::new("pod-b", Route::new("prio", held.partition, 1).unwrap())
        .unwrap()
        .with_partition_token(held.token);
    store
        .insert_batch(&assigned.route, vec![Trigger::once("guarded", due)])
        .await
        .unwrap();
    let job = store
        .claim_for(&assigned, 1, ttl)
        .await
        .unwrap()
        .pop()
        .unwrap();
    store.extend_lease(job.lease, ttl).await.unwrap();
    store.complete_trigger(job.lease).await.unwrap();
    store.release_partitions("prio", "pod-b").await.unwrap();
    assert!(matches!(
        store.claim_for(&assigned, 1, ttl).await,
        Err(SchedError::LeaseLost)
    ));
    let a3 = store
        .acquire_partitions("prio", "pod-a", 4, 4, ttl)
        .await
        .unwrap();
    assert_eq!(
        a3.iter().map(|l| l.partition).collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
    store.release_partitions("prio", "pod-a").await.unwrap();
    assert!(
        store
            .active_partition_owners("prio")
            .await
            .unwrap()
            .is_empty()
    );
}

/// A busy handler must not lease its backlog or block unrelated jobs.
/// # Panics
/// Panics if the healthy job cannot start while the limited handler is busy.
pub async fn handler_admission(store: Arc<dyn ClusterStore>) {
    let route = Route::new("handler-admission", 0, 1).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    let due = Utc::now() - Duration::from_secs(60);
    if store.supports_handler_batches() {
        // One transaction can fill unrestricted slots without reserving a
        // lease or recording history for the excess limited occurrence.
        let mut worker = Worker::new("batch", route.clone()).unwrap();
        worker.slots.insert("limited".into(), 1);
        let jobs = ["limited", "limited", "healthy", "healthy"]
            .into_iter()
            .enumerate()
            .map(|(index, name)| Trigger::once(name, due + Duration::from_secs(index as u64)))
            .collect::<Vec<_>>();
        let ids: Vec<_> = jobs.iter().map(|job| job.id).collect();
        store.insert_batch(&route, jobs).await.unwrap();
        let claims = store
            .claim_for(&worker, 4, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(
            claims.iter().map(|c| c.job.id).collect::<Vec<_>>(),
            [ids[0], ids[2], ids[3]]
        );
        assert!(store.history(ids[1], 0, 10).await.unwrap().is_empty());
        for claim in claims {
            store.complete_trigger(claim.lease).await.unwrap();
        }
        let next = store
            .claim_for(&worker, 4, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].job.id, ids[1]);
        store.complete_trigger(next[0].lease).await.unwrap();
    }
    let first = Trigger::once("limited", due).with_priority(Priority::Critical);
    let second =
        Trigger::once("limited", due + Duration::from_secs(1)).with_priority(Priority::Critical);
    let healthy = Trigger::once("healthy", due);
    let ids = (first.id, second.id, healthy.id);
    store
        .insert_batch(&route, vec![first, second, healthy])
        .await
        .unwrap();
    let mut scheduler = Scheduler::builder(store.clone())
        .concurrency(2)
        .build()
        .unwrap()
        .with_worker(Worker::new("mixed", route.clone()).unwrap());
    scheduler
        .limit_handler("limited", 1, Duration::ZERO, None)
        .unwrap();
    let stop = CancellationToken::new();
    let finish = stop.clone();
    scheduler.register_with_context("limited", move |ctx| async move {
        ctx.shutdown.cancelled().await;
        Ok(())
    });
    scheduler.register("healthy", move |_| {
        finish.cancel();
        async { Ok(()) }
    });
    timeout(Duration::from_secs(5), scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    for id in [ids.0, ids.2] {
        assert_eq!(
            store.get(id).await.unwrap().unwrap().state,
            State::Completed
        );
    }
    let pending = store.get(ids.1).await.unwrap().unwrap();
    assert_eq!(pending.state, State::Pending);
    assert_eq!(pending.retries, 0);
    assert!(store.history(ids.1, 0, 10).await.unwrap().is_empty());
    let stats = store.queue_stats(&route).await.unwrap();
    assert_eq!(stats.due, 1);
    store.administer(ids.1, Command::Cancel).await.unwrap();
}
