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
