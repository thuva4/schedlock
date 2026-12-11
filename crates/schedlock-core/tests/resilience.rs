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
    fail_first_renewal: bool,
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
    async fn claim_for(&self, worker: &Worker, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        if worker.route.partition() == 1 {
            return Err(offline());
        }
        self.claim_due_triggers(limit, ttl).await
    }
    async fn update(&self, lease: Lease, update: Update) -> Result<()> {
        if self.fail_first_renewal {
            if matches!(update, Update::Renew(_)) && self.writes.fetch_add(1, SeqCst) == 0 {
                return Err(offline());
            }
            return self.data.update(lease, update).await;
        }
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
        let health = scheduler.health();
        let stop = CancellationToken::new();
        let done = stop.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        scheduler.register("work", move |_| {
            assert!(health.is_ready());
            counter.fetch_add(1, SeqCst);
            done.cancel();
            async { Ok(()) }
        });
        let result = timeout(SECOND * 4, scheduler.run(stop)).await.unwrap();
        result.unwrap();
        let text = metrics.prometheus();
        assert!(
            text.contains(&format!(
                "schedlock_lease_losses_total {}\n",
                usize::from(ambiguous)
            )),
            "{text}"
        );
        assert_eq!(store.writes.load(SeqCst), 2);
        assert!(
            metrics
                .prometheus()
                .contains("schedlock_poll_errors_total 3\n")
        );
        assert!(
            metrics
                .prometheus()
                .contains("schedlock_write_errors_total 1\n")
        );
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
    let metrics = scheduler.metrics();
    let stop = CancellationToken::new();
    scheduler.register("work", move |_| {
        ready.cancel();
        std::future::pending()
    });
    let task = tokio::spawn(scheduler.run(stop.clone()));
    timeout(SECOND, started.cancelled()).await.unwrap();
    store.administer(id, Command::Cancel).await.unwrap();
    stop.cancel();
    timeout(SECOND * 2, task).await.unwrap().unwrap().unwrap();
    assert!(
        metrics
            .prometheus()
            .contains("schedlock_lease_losses_total 1\n")
    );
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

#[cfg(feature = "conformance")]
#[tokio::test]
async fn shared_queue_contract() {
    conformance::handler_errors(Arc::new(MemoryStore::default())).await;
    let shared = Arc::new(MemoryStore::default());
    conformance::retention(shared.clone()).await;
    conformance::administration(shared).await;
    conformance::outbox(Arc::new(MemoryStore::default())).await;
    conformance::routing(Arc::new(MemoryStore::default())).await;
    conformance::partitions_and_priority(Arc::new(MemoryStore::default())).await;
}

#[tokio::test]
async fn readiness_and_draining() {
    let store = Arc::new(MemoryStore::default());
    let mut scheduler = Scheduler::new(store.clone(), Config::default())
        .unwrap()
        .with_completion_batching();
    let health = scheduler.health();
    assert!(!health.is_live() && !health.is_ready());
    let stop = CancellationToken::new();
    let release = CancellationToken::new();
    let began = CancellationToken::new();
    let (wait, signal) = (release.clone(), began.clone());
    scheduler.register("wait", move |_| {
        let (wait, signal) = (wait.clone(), signal.clone());
        async move {
            signal.cancel();
            wait.cancelled().await;
            Ok(())
        }
    });
    let job = Trigger::once("wait", Utc::now());
    let id = job.id;
    store.insert(job).await.unwrap();
    let running = tokio::spawn(scheduler.run(stop.clone()));
    tokio::time::timeout(Duration::from_secs(5), async {
        began.cancelled().await;
        assert!(health.is_live() && health.is_ready());
        stop.cancel();
        while health.is_ready() {
            tokio::task::yield_now().await;
        }
        assert!(health.is_live());
        release.cancel();
        running.await.unwrap().unwrap();
        assert!(!health.is_live() && !health.is_ready());
        assert_eq!(
            store.get(id).await.unwrap().unwrap().state,
            State::Completed
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cooperative_handlers_observe_shutdown_and_lease_revocation() {
    for revoke in [false, true] {
        let store = Arc::new(MemoryStore::default());
        let trigger = Trigger::once("wait", Utc::now());
        let id = trigger.id;
        store.insert(trigger).await.unwrap();
        let mut scheduler = Scheduler::new(
            store.clone(),
            Config {
                heartbeat_interval: Duration::from_millis(20),
                lease_duration: SECOND,
                ..Config::default()
            },
        )
        .unwrap();
        let metrics = scheduler.metrics();
        let started = CancellationToken::new();
        let observed = CancellationToken::new();
        let saw_shutdown = Arc::new(AtomicUsize::new(0));
        let saw_lease_lost = Arc::new(AtomicUsize::new(0));
        let (ready, signal, s_flag, l_flag) = (
            started.clone(),
            observed.clone(),
            saw_shutdown.clone(),
            saw_lease_lost.clone(),
        );
        scheduler.register_with_context("wait", move |ctx| {
            let (ready, signal, s_flag, l_flag) = (
                ready.clone(),
                signal.clone(),
                s_flag.clone(),
                l_flag.clone(),
            );
            async move {
                assert_eq!(ctx.job.id, id);
                ready.cancel();
                ctx.cancellation.cancelled().await;
                s_flag.store(usize::from(ctx.shutdown.is_cancelled()), SeqCst);
                l_flag.store(usize::from(ctx.lease_lost.is_cancelled()), SeqCst);
                signal.cancel();
                Ok(())
            }
        });
        let stop = CancellationToken::new();
        let run = tokio::spawn(scheduler.run(stop.clone()));
        timeout(SECOND, started.cancelled()).await.unwrap();
        if revoke {
            store.administer(id, Command::Cancel).await.unwrap();
        } else {
            stop.cancel();
        }
        timeout(SECOND, observed.cancelled()).await.unwrap();
        stop.cancel();
        timeout(SECOND, run).await.unwrap().unwrap().unwrap();
        assert_eq!(saw_shutdown.load(SeqCst), usize::from(!revoke));
        assert_eq!(saw_lease_lost.load(SeqCst), usize::from(revoke));
        assert!(metrics.prometheus().contains(&format!(
            "schedlock_lease_losses_total {}\n",
            usize::from(revoke)
        )));
        let history = store.history(id, 0, 5).await.unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(
            history[1].event.kind,
            if revoke {
                EventKind::Cancelled
            } else {
                EventKind::Succeeded
            }
        );
    }
}

#[tokio::test]
async fn slow_interval_handler_preserves_alignment_and_rechecks_grace() {
    for policy in [
        MisfirePolicy::SkipMissed,
        MisfirePolicy::FireOnceNow,
        MisfirePolicy::CatchUpAll,
    ] {
        let base = Timestamp::from_timestamp(1_800_000_000, 0).unwrap();
        let seconds = Arc::new(AtomicUsize::new(0));
        let clock = seconds.clone();
        let store = MemoryStore::with_clock(move || base + SECOND * clock.load(SeqCst) as u32);
        let trigger = Trigger::interval("slow", base, SECOND * 60)
            .with_grace(SECOND * 5)
            .with_misfire(policy);
        let id = trigger.id;
        store.insert(trigger).await.unwrap();
        let first = store
            .claim_due_triggers(1, SECOND * 300)
            .await
            .unwrap()
            .pop()
            .unwrap();
        seconds.store(90, SeqCst);
        assert!(
            store
                .claim_due_triggers(1, SECOND * 300)
                .await
                .unwrap()
                .is_empty()
        );
        store.complete_trigger(first.lease).await.unwrap();
        let mut next = store.claim_due_triggers(1, SECOND * 300).await.unwrap();
        if policy == MisfirePolicy::SkipMissed {
            assert!(next.is_empty());
            assert_eq!(
                store.get(id).await.unwrap().unwrap().scheduled_at,
                base + SECOND * 120
            );
        } else {
            let second = next.pop().unwrap();
            assert_eq!(second.job.scheduled_at, base + SECOND * 60);
            seconds.store(180, SeqCst);
            store.complete_trigger(second.lease).await.unwrap();
            let third = store
                .claim_due_triggers(1, SECOND * 300)
                .await
                .unwrap()
                .pop()
                .unwrap();
            assert_eq!(third.job.scheduled_at, base + SECOND * 120);
            store.complete_trigger(third.lease).await.unwrap();
            assert_eq!(
                store.get(id).await.unwrap().unwrap().scheduled_at,
                base + SECOND
                    * if policy == MisfirePolicy::CatchUpAll {
                        180
                    } else {
                        240
                    }
            );
        }
    }
}

#[tokio::test]
async fn temporary_renewal_error_preserves_the_handler() {
    let store = Arc::new(Faults {
        fail_first_renewal: true,
        polls: AtomicUsize::new(3),
        ..Faults::default()
    });
    let trigger = Trigger::once("slow", Utc::now());
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    let stop = CancellationToken::new();
    let mut scheduler = Scheduler::builder(store.clone())
        .config(Config {
            concurrency: 1,
            heartbeat_interval: Duration::from_millis(20),
            lease_duration: SECOND,
            ..Config::default()
        })
        .build()
        .unwrap();
    let health = scheduler.health();
    let (calls, done, probe) = (store.clone(), stop.clone(), health.clone());
    scheduler.register_with_context("slow", move |ctx| {
        let (calls, done, health) = (calls.clone(), done.clone(), probe.clone());
        async move {
            let mut saw_unready = false;
            while calls.writes.load(SeqCst) < 2 || !health.is_ready() {
                if !health.is_ready() {
                    saw_unready = true;
                }
                sleep(Duration::from_millis(1)).await;
            }
            assert!(!ctx.cancellation.is_cancelled());
            assert!(saw_unready);
            assert!(health.is_live() && health.is_ready());
            done.cancel();
            while health.is_ready() {
                sleep(Duration::from_millis(1)).await;
            }
            assert!(health.is_live() && !health.is_ready());
            Ok(())
        }
    });
    let metrics = scheduler.metrics();
    timeout(SECOND * 3, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert!(!health.is_live() && !health.is_ready());
    assert!(
        metrics
            .prometheus()
            .contains("schedlock_renew_errors_total 1\n")
    );
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
}

#[tokio::test]
async fn execution_timeout_cancels_handler_before_abort() {
    let store = Arc::new(MemoryStore::default());
    let trigger = Trigger::once("slow", Utc::now());
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    let observed = CancellationToken::new();
    let seen = observed.clone();
    let stop = CancellationToken::new();
    let done = stop.clone();
    let mut scheduler = Scheduler::new(
        store.clone(),
        Config {
            concurrency: 1,
            poll_interval: Duration::from_millis(10),
            heartbeat_interval: Duration::from_millis(200),
            lease_duration: SECOND,
        },
    )
    .unwrap()
    .with_resilience(Resilience {
        execution_timeout: Duration::from_millis(60),
        store_timeout: Duration::from_millis(40),
        max_poll_backoff: Duration::from_millis(80),
    })
    .unwrap()
    .with_cancellation_grace(Duration::from_millis(80))
    .unwrap();
    let metrics = scheduler.metrics();
    scheduler.register_with_context("slow", move |ctx| {
        let (seen, done) = (seen.clone(), done.clone());
        async move {
            ctx.cancellation.cancelled().await;
            assert!(!ctx.shutdown.is_cancelled());
            assert!(!ctx.lease_lost.is_cancelled());
            seen.cancel();
            done.cancel();
            std::future::pending::<()>().await;
            Ok(())
        }
    });
    timeout(SECOND * 3, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert!(observed.is_cancelled());
    let row = store.get(id).await.unwrap().unwrap();
    assert_eq!(row.state, State::DeadLetter);
    assert_eq!(row.last_error.as_deref(), Some("execution timeout"));
    assert!(
        metrics
            .prometheus()
            .contains("schedlock_timeouts_total 1\n")
    );
}

struct FlakyFinalWrite {
    data: MemoryStore,
    complete_attempts: AtomicUsize,
}

#[async_trait]
impl JobStore for FlakyFinalWrite {
    async fn insert(&self, trigger: Trigger) -> Result<()> {
        self.data.insert(trigger).await
    }
    async fn get(&self, id: Uuid) -> Result<Option<Record>> {
        self.data.get(id).await
    }
    async fn claim_due_triggers(&self, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        self.data.claim_due_triggers(limit, ttl).await
    }
    async fn update(&self, lease: Lease, update: Update) -> Result<()> {
        if matches!(update, Update::Complete) && self.complete_attempts.fetch_add(1, SeqCst) < 4 {
            return Err(offline());
        }
        self.data.update(lease, update).await
    }
}

#[tokio::test]
async fn final_write_retries_renew_lease() {
    let store = Arc::new(FlakyFinalWrite {
        data: MemoryStore::default(),
        complete_attempts: AtomicUsize::new(0),
    });
    let trigger = Trigger::once("work", Utc::now());
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let stop = CancellationToken::new();
    let done = stop.clone();
    let mut scheduler = Scheduler::new(
        store.clone(),
        Config {
            concurrency: 1,
            poll_interval: Duration::from_millis(10),
            heartbeat_interval: Duration::from_millis(30),
            lease_duration: Duration::from_millis(120),
        },
    )
    .unwrap()
    .with_resilience(Resilience {
        execution_timeout: SECOND,
        store_timeout: Duration::from_millis(30),
        max_poll_backoff: Duration::from_millis(80),
    })
    .unwrap();
    let metrics = scheduler.metrics();
    scheduler.register("work", move |_| {
        count.fetch_add(1, SeqCst);
        done.cancel();
        async { Ok(()) }
    });
    timeout(SECOND * 3, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(SeqCst), 1);
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
    let text = metrics.prometheus();
    assert!(text.contains("schedlock_write_errors_total 4\n"), "{text}");
    assert!(text.contains("schedlock_lease_losses_total 0\n"), "{text}");
}

#[derive(Clone, Copy)]
enum BatchBehavior {
    Delay,
    Panic,
    Retry,
    Reject,
}

struct SlowBatchStore {
    behavior: BatchBehavior,
    data: MemoryStore,
    batches: AtomicUsize,
}

#[async_trait]
impl JobStore for SlowBatchStore {
    async fn insert(&self, trigger: Trigger) -> Result<()> {
        self.data.insert(trigger).await
    }
    async fn get(&self, id: Uuid) -> Result<Option<Record>> {
        self.data.get(id).await
    }
    async fn claim_due_triggers(&self, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        self.data.claim_due_triggers(limit, ttl).await
    }
    async fn update(&self, lease: Lease, update: Update) -> Result<()> {
        self.data.update(lease, update).await
    }
    async fn complete_batch(&self, leases: &[Lease]) -> Result<Vec<Result<()>>> {
        self.batches.fetch_add(1, SeqCst);
        match self.behavior {
            BatchBehavior::Delay => sleep(Duration::from_millis(70)).await,
            BatchBehavior::Panic => panic!("injected writer failure"),
            BatchBehavior::Retry => return Err(offline()),
            BatchBehavior::Reject => return Err(SchedError::Invalid("rejected")),
        }
        self.data.complete_batch(leases).await
    }
}

#[tokio::test]
async fn batched_completion_waits_past_store_timeout_without_duplicate_lease_loss() {
    let store = Arc::new(SlowBatchStore {
        behavior: BatchBehavior::Delay,
        data: MemoryStore::default(),
        batches: AtomicUsize::new(0),
    });
    let first = Trigger::once("work", Utc::now()).payload(1);
    let second = Trigger::once("work", Utc::now()).payload(2);
    let (id1, id2) = (first.id, second.id);
    store.insert(first).await.unwrap();
    store.insert(second).await.unwrap();
    let completed = Arc::new(AtomicUsize::new(0));
    let done = CancellationToken::new();
    let stop = done.clone();
    let mut scheduler = Scheduler::new(
        store.clone(),
        Config {
            concurrency: 2,
            poll_interval: Duration::from_millis(10),
            heartbeat_interval: Duration::from_millis(25),
            lease_duration: Duration::from_millis(110),
        },
    )
    .unwrap()
    .with_resilience(Resilience {
        execution_timeout: SECOND,
        store_timeout: Duration::from_millis(90),
        max_poll_backoff: Duration::from_millis(100),
    })
    .unwrap()
    .with_completion_batching();
    let metrics = scheduler.metrics();
    scheduler.register("work", move |job| {
        let completed = completed.clone();
        let done = done.clone();
        async move {
            if job.payload == 2 {
                // Enter the second batch after the first slow batch is already in flight.
                sleep(Duration::from_millis(20)).await;
            }
            if completed.fetch_add(1, SeqCst) + 1 == 2 {
                done.cancel();
            }
            Ok(())
        }
    });
    timeout(SECOND * 3, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        store.get(id1).await.unwrap().unwrap().state,
        State::Completed
    );
    assert_eq!(
        store.get(id2).await.unwrap().unwrap().state,
        State::Completed
    );
    let text = metrics.prometheus();
    assert!(text.contains("schedlock_write_errors_total 0\n"), "{text}");
    assert!(text.contains("schedlock_lease_losses_total 0\n"), "{text}");
}

#[tokio::test]
async fn metrics_registry_renders_labeled_series_and_lag_and_error_breakdown() {
    let store = Arc::new(MemoryStore::default().with_retry_jitter(Jitter::None));
    let route_a = Route::new("alpha", 1, 1).unwrap();
    let route_b = Route::new("beta", 2, 1).unwrap();
    store.declare_queue(&route_a, 0).await.unwrap();
    store.declare_queue(&route_b, 0).await.unwrap();

    let past = Utc::now() - chrono::Duration::milliseconds(25);
    let retry_policy = RetryPolicy::exponential(Duration::from_millis(5), Duration::from_millis(5))
        .with_max_retries(1);

    let ok_job = Trigger::once("ok", past);
    let transient_job = Trigger::once("flaky", past).with_retry(retry_policy);
    let perm_job = Trigger::once("bad", past);
    let panic_job = Trigger::once("boom", past);
    let missing_job = Trigger::once("unregistered", past);
    let (ok_id, flaky_id, bad_id, boom_id, missing_id) = (
        ok_job.id,
        transient_job.id,
        perm_job.id,
        panic_job.id,
        missing_job.id,
    );
    store
        .insert_batch(&route_a, vec![ok_job, transient_job, perm_job])
        .await
        .unwrap();
    store
        .insert_batch(&route_b, vec![panic_job, missing_job])
        .await
        .unwrap();

    let cfg = Config {
        concurrency: 4,
        poll_interval: Duration::from_millis(10),
        ..Config::default()
    };
    let mut sched_a = Scheduler::new(store.clone(), cfg)
        .unwrap()
        .with_worker(Worker::new("worker-a", route_a).unwrap());
    let mut sched_b = Scheduler::new(store.clone(), cfg)
        .unwrap()
        .with_worker(Worker::new("worker-b", route_b).unwrap());

    let registry = MetricsRegistry::new();
    registry.register(sched_a.metrics());
    registry.register(sched_b.metrics());

    sched_a.register("ok", |_| async { Ok(()) });
    sched_a.register_with_context("flaky", |ctx| async move {
        if ctx.job.retries == 0 {
            Err(JobError::Transient("retry me".into()))
        } else {
            Ok(())
        }
    });
    sched_a.register_with_context("bad", |_| async {
        Err(JobError::Permanent("invalid".into()))
    });
    sched_b.register("boom", |_| async { panic!("kapow") });

    let stop = CancellationToken::new();
    let run_a = tokio::spawn(sched_a.run(stop.clone()));
    let run_b = tokio::spawn(sched_b.run(stop.clone()));

    timeout(SECOND * 3, async {
        while store.get(ok_id).await.unwrap().unwrap().state != State::Completed
            || store.get(flaky_id).await.unwrap().unwrap().state != State::Completed
            || store.get(bad_id).await.unwrap().unwrap().state != State::DeadLetter
            || store.get(boom_id).await.unwrap().unwrap().state != State::DeadLetter
            || store.get(missing_id).await.unwrap().unwrap().state != State::DeadLetter
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    run_a.await.unwrap().unwrap();
    run_b.await.unwrap().unwrap();

    let doc = registry.prometheus();
    assert_eq!(
        doc.matches("# TYPE schedlock_claims_total counter").count(),
        1,
        "{doc}"
    );
    assert_eq!(
        doc.matches("# TYPE schedlock_start_lag_seconds histogram")
            .count(),
        1,
        "{doc}"
    );
    assert_eq!(
        doc.matches("# TYPE schedlock_execution_seconds histogram")
            .count(),
        1,
        "{doc}"
    );
    for expected in [
        "schedlock_claims_total{queue=\"alpha\",partition=\"1\"} 4",
        "schedlock_successes_total{queue=\"alpha\",partition=\"1\"} 2",
        "schedlock_transient_failures_total{queue=\"alpha\",partition=\"1\"} 1",
        "schedlock_permanent_failures_total{queue=\"alpha\",partition=\"1\"} 1",
        "schedlock_retries_total{queue=\"alpha\",partition=\"1\"} 1",
        "schedlock_start_lag_seconds_count{queue=\"alpha\",partition=\"1\"} 4",
        "schedlock_claims_total{queue=\"beta\",partition=\"2\"} 2",
        "schedlock_panics_total{queue=\"beta\",partition=\"2\"} 1",
        "schedlock_missing_handlers_total{queue=\"beta\",partition=\"2\"} 1",
        "schedlock_start_lag_seconds_count{queue=\"beta\",partition=\"2\"} 2",
        "schedlock_poll_seconds_total{queue=\"alpha\",partition=\"1\"}",
        "schedlock_poll_seconds_total{queue=\"beta\",partition=\"2\"}",
    ] {
        assert!(doc.contains(expected), "missing `{expected}` in:\n{doc}");
    }
}

#[tokio::test]
async fn memory_store_with_history_disabled_still_purges_completed() {
    let store = Arc::new(MemoryStore::default().with_history(false));
    let job = Trigger::once("work", Utc::now() - chrono::Duration::seconds(1));
    let id = job.id;
    store.insert(job).await.unwrap();
    let mut scheduler = Scheduler::new(
        store.clone(),
        Config {
            poll_interval: Duration::from_millis(10),
            ..Config::default()
        },
    )
    .unwrap();
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("work", move |_| {
        done.cancel();
        async { Ok(()) }
    });
    timeout(SECOND * 2, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
    assert!(store.history(id, 0, 10).await.unwrap().is_empty());
    let purged = store
        .purge_completed_before(Utc::now() + chrono::Duration::hours(1))
        .await
        .unwrap();
    assert_eq!(purged, 1);
    assert!(store.get(id).await.unwrap().is_none());
}

#[tokio::test]
async fn priority_claims_higher_priority_due_jobs_first() {
    let store = Arc::new(MemoryStore::default());
    let due = Utc::now() - chrono::Duration::seconds(5);
    let low = Trigger::once("prio", due).with_priority(Priority::Low);
    let normal = Trigger::once("prio", due).with_priority(Priority::Normal);
    let high = Trigger::once("prio", due).with_priority(Priority::High);
    let critical = Trigger::once("prio", due).with_priority(Priority::Critical);
    let expected = vec![critical.id, high.id, normal.id, low.id];
    store
        .insert_batch(&Route::default(), vec![low, normal, high, critical])
        .await
        .unwrap();

    let mut scheduler = Scheduler::new(
        store,
        Config {
            concurrency: 1,
            poll_interval: Duration::from_millis(10),
            ..Config::default()
        },
    )
    .unwrap();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = seen.clone();
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("prio", move |job| {
        let log = log.clone();
        let done = done.clone();
        async move {
            let mut guard = log.lock().unwrap();
            guard.push(job.id);
            if guard.len() == 4 {
                done.cancel();
            }
            Ok(())
        }
    });
    timeout(SECOND * 2, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), expected);
}

#[tokio::test]
async fn dynamic_partition_rebalancing_and_failover() {
    let store = Arc::new(MemoryStore::default());
    let base = Route::new("dyn", 0, 1).unwrap();
    store.declare_queue(&base, 0).await.unwrap();
    let cfg = Config {
        concurrency: 2,
        poll_interval: Duration::from_millis(10),
        lease_duration: Duration::from_millis(500),
        heartbeat_interval: Duration::from_millis(20),
    };
    let mut sched_a = Scheduler::new(store.clone(), cfg)
        .unwrap()
        .with_worker(Worker::new("pod-a", base.clone()).unwrap())
        .with_dynamic_partitions(store.clone(), 4, 4)
        .unwrap();
    let mut sched_b = Scheduler::new(store.clone(), cfg)
        .unwrap()
        .with_worker(Worker::new("pod-b", base).unwrap())
        .with_dynamic_partitions(store.clone(), 4, 4)
        .unwrap();
    sched_a.register("work", |_| async { Ok(()) });
    sched_b.register("work", |_| async { Ok(()) });

    let stop_a = CancellationToken::new();
    let stop_b = CancellationToken::new();
    let run_a = tokio::spawn(sched_a.run(stop_a.clone()));
    timeout(SECOND * 2, async {
        while store.active_partition_owners("dyn").await.unwrap() != vec!["pod-a"] {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let run_b = tokio::spawn(sched_b.run(stop_b.clone()));
    timeout(SECOND * 2, async {
        while store.active_partition_owners("dyn").await.unwrap() != vec!["pod-a", "pod-b"] {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    stop_a.cancel();
    timeout(SECOND * 2, run_a).await.unwrap().unwrap().unwrap();

    let mut ids = Vec::new();
    for part in 0..4u16 {
        let route = Route::new("dyn", part, 1).unwrap();
        let job = Trigger::once("work", Utc::now() - chrono::Duration::seconds(1));
        ids.push(job.id);
        store.insert_batch(&route, vec![job]).await.unwrap();
    }
    timeout(SECOND * 2, async {
        for &id in &ids {
            while store.get(id).await.unwrap().unwrap().state != State::Completed {
                sleep(Duration::from_millis(5)).await;
            }
        }
    })
    .await
    .unwrap();
    stop_b.cancel();
    timeout(SECOND * 2, run_b).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn wakeup_interrupts_idle_polling() {
    let store = Arc::new(MemoryStore::default());
    let wakeup = Arc::new(ChannelWakeup::new());
    let mut scheduler = Scheduler::new(
        store.clone(),
        Config {
            concurrency: 1,
            poll_interval: Duration::from_secs(5),
            ..Config::default()
        },
    )
    .unwrap()
    .with_wakeup(wakeup.clone());
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("fast", move |_| {
        done.cancel();
        async { Ok(()) }
    });
    let run = tokio::spawn(scheduler.run(stop));
    sleep(Duration::from_millis(30)).await;
    let started = std::time::Instant::now();
    store
        .insert(Trigger::once(
            "fast",
            Utc::now() - chrono::Duration::seconds(1),
        ))
        .await
        .unwrap();
    wakeup.notify_one();
    timeout(Duration::from_millis(500), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(started.elapsed() < Duration::from_millis(400));
}

#[tokio::test]
async fn background_retention_runner_purges_and_prunes() {
    let store = Arc::new(MemoryStore::default());
    let job = Trigger::once("work", Utc::now() - chrono::Duration::seconds(1));
    let id = job.id;
    store.insert(job).await.unwrap();
    let claim = store
        .claim_due_triggers(1, Duration::from_secs(10))
        .await
        .unwrap()
        .pop()
        .unwrap();
    store.complete_trigger(claim.lease).await.unwrap();
    assert!(store.get(id).await.unwrap().is_some());
    assert!(!store.history(id, 0, 10).await.unwrap().is_empty());

    let stop = CancellationToken::new();
    let cfg = RetentionConfig::default()
        .with_interval(Duration::from_millis(10))
        .with_completed_ttl(Some(Duration::ZERO))
        .with_history_ttl(Some(Duration::ZERO));
    let runner = tokio::spawn(run_retention(store.clone(), cfg, stop.clone()));
    timeout(SECOND * 2, async {
        while store.get(id).await.unwrap().is_some()
            || !store.history(id, 0, 10).await.unwrap().is_empty()
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    timeout(SECOND * 2, runner).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn a_failing_partition_does_not_strand_an_existing_claim() {
    let store = Arc::new(Faults {
        polls: AtomicUsize::new(3),
        writes: AtomicUsize::new(1),
        ..Faults::default()
    });
    let trigger = Trigger::once("work", Utc::now());
    let id = trigger.id;
    store.insert(trigger).await.unwrap();
    let mut scheduler = Scheduler::builder(store.clone())
        .concurrency(2)
        .build()
        .unwrap()
        .with_dynamic_partitions(Arc::new(MemoryStore::default()), 2, 2)
        .unwrap();
    scheduler.register("work", |_| async { Ok(()) });
    let metrics = scheduler.metrics();
    let stop = CancellationToken::new();
    let running = tokio::spawn(scheduler.run(stop.clone()));
    timeout(SECOND, async {
        while !metrics
            .prometheus()
            .contains("schedlock_poll_errors_total 1\n")
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    running.await.unwrap().unwrap();
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
}

#[tokio::test]
async fn failed_writer_and_final_write_errors_stop_admission_without_replaying_handlers() {
    for behavior in [
        BatchBehavior::Panic,
        BatchBehavior::Retry,
        BatchBehavior::Reject,
    ] {
        let store = Arc::new(SlowBatchStore {
            behavior,
            data: MemoryStore::default(),
            batches: AtomicUsize::new(0),
        });
        let job = Trigger::once("work", Utc::now());
        let id = job.id;
        store.insert(job).await.unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let mut s = Scheduler::new(
            store.clone(),
            Config {
                heartbeat_interval: Duration::from_millis(20),
                lease_duration: Duration::from_millis(200),
                ..Default::default()
            },
        )
        .unwrap()
        .with_completion_batching()
        .with_persistence_limits(Duration::from_millis(350), SECOND)
        .unwrap();
        let health = s.health();
        s.register("work", move |_| {
            observed.fetch_add(1, SeqCst);
            async { Ok(()) }
        });
        let result = timeout(SECOND * 2, s.run(CancellationToken::new()))
            .await
            .unwrap();
        assert!(result.is_err());
        assert!(!health.is_live());
        assert_eq!(calls.load(SeqCst), 1);
        if matches!(behavior, BatchBehavior::Retry) {
            assert!(store.batches.load(SeqCst) > 1);
        } else {
            assert_eq!(store.batches.load(SeqCst), 1);
        }
        assert_eq!(store.get(id).await.unwrap().unwrap().state, State::Running);
    }
}

#[tokio::test]
async fn shutdown_is_bounded_even_with_a_stuck_handler() {
    let store = Arc::new(MemoryStore::default());
    store
        .insert(Trigger::once("stuck", Utc::now()))
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let mut s = Scheduler::new(store, Config::default())
        .unwrap()
        .with_persistence_limits(SECOND, Duration::from_millis(50))
        .unwrap();
    let health = s.health();
    s.register("stuck", move |_| {
        cancel.cancel();
        std::future::pending()
    });
    let err = timeout(SECOND, s.run(stop)).await.unwrap().unwrap_err();
    assert_eq!(err.diagnostic_code(), "timeout");
    assert!(!health.is_live());
}

#[tokio::test]
async fn retention_uses_the_store_clock_and_payload_limits_include_escapes() {
    let now = Utc::now() - Duration::from_secs(8 * 86400);
    let store = MemoryStore::with_clock(move || now);
    assert!(
        store
            .insert(Trigger::once("large", now).payload("\\".repeat(800_000)))
            .await
            .is_err()
    );
    let job = Trigger::once("work", now - SECOND);
    store.insert(job).await.unwrap();
    let claim = store
        .claim_due_triggers(1, SECOND)
        .await
        .unwrap()
        .pop()
        .unwrap();
    store.complete_trigger(claim.lease).await.unwrap();
    assert_eq!(
        run_retention_sweep(&store, &RetentionConfig::default())
            .await
            .unwrap()
            .triggers_purged,
        0
    );
}

#[tokio::test]
async fn registry_coalesces_routes_and_ignores_duplicate_handles() {
    let registry = MetricsRegistry::new();
    for _ in 0..2 {
        let store = Arc::new(MemoryStore::default());
        store
            .insert(Trigger::once("work", Utc::now()))
            .await
            .unwrap();
        let mut scheduler = Scheduler::new(store.clone(), Config::default())
            .unwrap()
            .with_dynamic_partitions(store, 2, 2)
            .unwrap();
        registry.register(scheduler.metrics());
        registry.register(scheduler.metrics());
        let stop = CancellationToken::new();
        let cancel = stop.clone();
        scheduler.register("work", move |_| {
            cancel.cancel();
            async { Ok(()) }
        });
        timeout(SECOND, scheduler.run(stop)).await.unwrap().unwrap();
    }
    let text = registry.prometheus();
    let mut series = std::collections::HashSet::new();
    for line in text.lines().filter(|line| !line.starts_with('#')) {
        assert!(
            series.insert(line.split_whitespace().next().unwrap()),
            "{line}"
        );
    }
    for name in [
        "claims_total",
        "execution_seconds_count",
        "start_lag_seconds_count",
    ] {
        assert!(
            text.contains(&format!(
                "schedlock_{name}{{queue=\"default\",partition=\"dynamic\"}} 2"
            )),
            "{text}"
        );
    }
}

#[tokio::test]
async fn strict_registration_preserves_unhandled_occurrences_for_recovery() {
    let store = Arc::new(MemoryStore::default());
    let job = Trigger::once("v2", Utc::now());
    let id = job.id;
    store.insert(job).await.unwrap();
    let s = Scheduler::new(store.clone(), Config::default())
        .unwrap()
        .with_strict_handlers();
    let result = timeout(SECOND, s.run(CancellationToken::new()))
        .await
        .unwrap();
    assert!(matches!(result, Err(SchedError::Invalid(_))));
    let row = store.get(id).await.unwrap().unwrap();
    assert_eq!(row.state, State::Running);
    assert_eq!(row.retries, 0);
}

#[tokio::test]
async fn handler_limits_serialize_and_pause_new_starts_after_failure() {
    let store = Arc::new(MemoryStore::default());
    for _ in 0..3 {
        store
            .insert(Trigger::once("api", Utc::now()))
            .await
            .unwrap();
    }
    let mut scheduler = Scheduler::new(store, Config::default()).unwrap();
    scheduler
        .limit_handler(
            "api",
            1,
            Duration::from_millis(25),
            Some((1, Duration::from_millis(80))),
        )
        .unwrap();
    let times = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = times.clone();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    scheduler.register("api", move |_| {
        let n = {
            let mut starts = observed.lock().unwrap();
            starts.push(tokio::time::Instant::now());
            starts.len()
        };
        let done = cancel.clone();
        async move {
            if n == 1 {
                return Err("upstream unavailable".to_owned());
            }
            if n == 2 {
                sleep(Duration::from_millis(50)).await;
            }
            if n == 3 {
                done.cancel();
            }
            Ok(())
        }
    });
    timeout(SECOND * 3, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    let starts = times.lock().unwrap();
    assert_eq!(starts.len(), 3);
    assert!(starts[1] - starts[0] >= Duration::from_millis(80));
    assert!(starts[2] - starts[1] >= Duration::from_millis(50));
}

#[cfg(feature = "conformance")]
#[tokio::test]
async fn limited_handlers_leave_capacity_for_other_work() {
    conformance::handler_admission(Arc::new(MemoryStore::default())).await;
}

#[tokio::test(start_paused = true)]
async fn default_drain_allows_a_long_handler_to_finish() {
    let store = Arc::new(MemoryStore::default());
    let job = Trigger::once("work", Utc::now());
    let id = job.id;
    store.insert(job).await.unwrap();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let mut scheduler = Scheduler::new(store.clone(), Config::default()).unwrap();
    scheduler.register("work", move |_| {
        cancel.cancel();
        async {
            sleep(SECOND * 120).await;
            Ok(())
        }
    });
    scheduler.run(stop).await.unwrap();
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        State::Completed
    );
}

#[tokio::test(start_paused = true)]
async fn open_breaker_does_not_charge_execution_timeout_before_start() {
    let store = Arc::new(MemoryStore::default());
    for _ in 0..2 {
        store
            .insert(Trigger::once("limited", Utc::now()))
            .await
            .unwrap();
    }
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let mut scheduler = Scheduler::new(store.clone(), Config::default())
        .unwrap()
        .with_resilience(Resilience {
            execution_timeout: SECOND,
            ..Resilience::default()
        })
        .unwrap();
    scheduler
        .limit_handler("limited", 1, Duration::ZERO, Some((1, SECOND * 10)))
        .unwrap();
    let starts = Arc::new(AtomicUsize::new(0));
    let calls = starts.clone();
    let metrics = scheduler.metrics();
    scheduler.register("limited", move |_| {
        let first = calls.fetch_add(1, SeqCst) == 0;
        let done = cancel.clone();
        async move {
            if first {
                return Err("retry later".into());
            }
            done.cancel();
            Ok(())
        }
    });
    timeout(SECOND * 15, scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(starts.load(SeqCst), 2);
    assert!(
        metrics
            .prometheus()
            .contains("schedlock_timeouts_total 0\n")
    );
}
