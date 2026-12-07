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
    fail_completes: AtomicUsize,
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
        if matches!(update, Update::Complete)
            && self
                .fail_completes
                .fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                .is_ok()
        {
            return Err(offline());
        }
        self.data.update(lease, update).await
    }
}

#[tokio::test]
async fn final_write_retries_renew_lease() {
    let store = Arc::new(FlakyFinalWrite {
        data: MemoryStore::default(),
        fail_completes: AtomicUsize::new(4),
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

struct SlowBatchStore {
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
        if self.batches.fetch_add(1, SeqCst) < 2 {
            sleep(Duration::from_millis(70)).await;
        }
        self.data.complete_batch(leases).await
    }
}

#[tokio::test]
async fn batched_completion_waits_past_store_timeout_without_duplicate_lease_loss() {
    let store = Arc::new(SlowBatchStore {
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
            heartbeat_interval: Duration::from_millis(400),
            lease_duration: SECOND * 2,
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
