use async_trait::async_trait;
use schedlock_core::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::time::{sleep, timeout};

const SECOND: Duration = Duration::from_secs(1);

#[derive(Default)]
struct Faults {
    data: MemoryStore,
    polls: AtomicUsize,
    writes: AtomicUsize,
    ambiguous: bool,
}

fn offline() -> SchedError {
    SchedError::store(std::io::Error::other("offline"))
}

#[async_trait]
impl JobStore for Faults {
    async fn insert(&self, trigger: Trigger) -> Result<()> {
        self.data.insert(trigger).await
    }
    async fn get(&self, id: Uuid) -> Result<Option<Record>> {
        self.data.get(id).await
    }
    async fn claim_due_triggers(&self, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        match self.polls.fetch_add(1, SeqCst) {
            0 => std::future::pending().await,
            1 | 2 => Err(offline()),
            _ => self.data.claim_due_triggers(limit, ttl).await,
        }
    }
    async fn update(&self, lease: Lease, update: Update) -> Result<()> {
        if self.writes.fetch_add(1, SeqCst) == 0 {
            if self.ambiguous {
                self.data.update(lease, update).await?;
            }
            return Err(offline());
        }
        self.data.update(lease, update).await
    }
}

fn runner(store: Arc<dyn JobStore>) -> Scheduler {
    Scheduler::new(
        store,
        Config {
            concurrency: 1,
            poll_interval: Duration::from_millis(10),
            heartbeat_interval: Duration::from_millis(50),
            lease_duration: SECOND,
        },
    )
    .unwrap()
    .with_resilience(Resilience {
        execution_timeout: Duration::from_millis(120),
        store_timeout: Duration::from_millis(40),
        max_poll_backoff: Duration::from_millis(80),
    })
    .unwrap()
}

#[tokio::test]
async fn outage_hung_poll_and_uncertain_commit() {
    for ambiguous in [false, true] {
        let store = Arc::new(Faults {
            ambiguous,
            ..Faults::default()
        });
        let t = Trigger::once("work", Utc::now());
        let id = t.id;
        store.insert(t).await.unwrap();
        let mut scheduler = runner(store.clone());
        let metrics = scheduler.metrics();
        let stop = CancellationToken::new();
        let done = stop.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        scheduler.register("work", move |_| {
            counter.fetch_add(1, SeqCst);
            done.cancel();
            async { Ok(()) }
        });
        let result = timeout(SECOND * 4, scheduler.run(stop)).await.unwrap();
        if ambiguous {
            assert!(matches!(result, Err(SchedError::LeaseLost)));
        } else {
            result.unwrap();
        }
        assert_eq!(store.writes.load(SeqCst), 2);
        assert_eq!(calls.load(SeqCst), 1);
        assert_eq!(
            store.get(id).await.unwrap().unwrap().state,
            State::Completed
        );
        assert!(
            metrics
                .prometheus()
                .contains("schedlock_store_errors_total 4\n")
        );
    }
}

#[tokio::test]
async fn timeout_drains_and_dead_letters() {
    let store = Arc::new(MemoryStore::default());
    let trigger = Trigger::once("secret-handler", Utc::now()).payload("secret-data");
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    let mut scheduler = runner(store.clone());
    let metrics = scheduler.metrics();
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("secret-handler", move |_| {
        done.cancel();
        std::future::pending()
    });
    timeout(SECOND * 3, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    let row = store.get(id).await.unwrap().unwrap();
    assert_eq!(row.state, State::DeadLetter);
    assert_eq!(row.last_error.as_deref(), Some("execution timeout"));
    let text = metrics.prometheus();
    for line in [
        "schedlock_timeouts_total 1",
        "schedlock_active 0",
        "schedlock_failures_total 1",
        "schedlock_execution_seconds_count 1",
        "schedlock_execution_seconds_bucket{le=\"+Inf\"} 1",
    ] {
        assert!(text.lines().any(|l| l == line), "{text}");
    }
    assert!(!text.contains("secret") && !text.contains(&id.to_string()));
}

#[tokio::test]
async fn lost_heartbeat_aborts_handler() {
    let store = Arc::new(MemoryStore::default());
    let t = Trigger::once("work", Utc::now());
    let id = t.id;
    store.insert(t).await.unwrap();
    let started = CancellationToken::new();
    let ready = started.clone();
    let mut scheduler = runner(store.clone());
    let stop = CancellationToken::new();
    scheduler.register("work", move |_| {
        ready.cancel();
        std::future::pending()
    });
    let task = tokio::spawn(scheduler.run(stop.clone()));
    timeout(SECOND, started.cancelled()).await.unwrap();
    store.administer(id, Command::Cancel).await.unwrap();
    stop.cancel();
    assert!(matches!(
        timeout(SECOND * 2, task).await.unwrap().unwrap(),
        Err(SchedError::LeaseLost)
    ));
    assert_eq!(
        store
            .history(id, 0, 10)
            .await
            .unwrap()
            .last()
            .unwrap()
            .event
            .kind,
        EventKind::Cancelled
    );
}

#[tokio::test]
async fn crashed_replica_is_replaced() {
    let store = Arc::new(MemoryStore::default());
    let trigger = Trigger::once("work", Utc::now());
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    let first = store
        .claim_due_triggers(1, Duration::from_millis(50))
        .await
        .unwrap()
        .pop()
        .unwrap();
    sleep(Duration::from_millis(80)).await;
    let stop = CancellationToken::new();
    let done = stop.clone();
    let mut scheduler = runner(store.clone());
    scheduler.register("work", move |_| {
        done.cancel();
        async { Ok(()) }
    });
    timeout(SECOND * 2, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        store.complete_trigger(first.lease).await,
        Err(SchedError::LeaseLost)
    ));
    assert_eq!(
        store.history(id, 0, 10).await.unwrap()[1].event.kind,
        EventKind::Reclaimed
    );
}

#[test]
fn retry_jitter_is_bounded_and_optional() {
    let at = Timestamp::from_timestamp(1735689600, 0).unwrap();
    for jitter in [Jitter::Equal, Jitter::None] {
        let mut trigger = Trigger::once("retry", at);
        trigger.retry.max_retries = 1;
        for _ in 0..100 {
            let mut row = Record::pending(trigger.clone()).unwrap();
            let lease = row.claim(at, SECOND).unwrap().unwrap().lease;
            row.update_event(lease, at, Update::Fail("retry".into()), jitter)
                .unwrap();
            let delay = (row.available_at - at).num_microseconds().unwrap();
            assert!((500_000..=1_000_000).contains(&delay));
            if matches!(jitter, Jitter::None) {
                assert_eq!(delay, 1_000_000);
            }
        }
    }
}
