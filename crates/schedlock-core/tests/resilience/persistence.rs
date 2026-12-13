use super::*;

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
