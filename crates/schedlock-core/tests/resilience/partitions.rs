use super::*;
use tokio::sync::{mpsc, oneshot};

// Control only partition acquisition. Use the real store for claims and writes.
struct Coordinator {
    data: Arc<MemoryStore>,
    requests: mpsc::UnboundedSender<oneshot::Sender<Result<()>>>,
}

#[async_trait]
impl PartitionStore for Coordinator {
    async fn acquire_partitions(
        &self,
        queue: &str,
        owner: &str,
        count: u16,
        cap: u16,
        ttl: Duration,
    ) -> Result<Vec<PartitionLease>> {
        let (tx, rx) = oneshot::channel();
        self.requests.send(tx).unwrap();
        rx.await.unwrap()?;
        self.data
            .acquire_partitions(queue, owner, count, cap, ttl)
            .await
    }
    async fn release_partitions(&self, queue: &str, owner: &str) -> Result<()> {
        self.data.release_partitions(queue, owner).await
    }
    async fn active_partition_owners(&self, queue: &str) -> Result<Vec<String>> {
        self.data.active_partition_owners(queue).await
    }
}

#[async_trait]
impl JobStore for Coordinator {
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
}

#[async_trait]
impl AdminStore for Coordinator {
    async fn administer(&self, id: Uuid, command: Command) -> Result<()> {
        self.data.administer(id, command).await
    }
    async fn list(
        &self,
        state: Option<State>,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Summary>> {
        self.data.list(state, after, limit).await
    }
    async fn history(&self, id: Uuid, after: i64, limit: u32) -> Result<Vec<HistoryEntry>> {
        self.data.history(id, after, limit).await
    }
    async fn prune_history(&self, before: Timestamp) -> Result<u64> {
        self.data.prune_history(before).await
    }
}

#[async_trait]
impl ClusterStore for Coordinator {
    async fn declare_queue(&self, route: &Route, max: u32) -> Result<()> {
        self.data.declare_queue(route, max).await
    }
    async fn register_once(&self, key: &ScheduleKey, route: &Route, job: Trigger) -> Result<Uuid> {
        self.data.register_once(key, route, job).await
    }
    async fn insert_batch(&self, route: &Route, jobs: Vec<Trigger>) -> Result<()> {
        self.data.insert_batch(route, jobs).await
    }
    async fn owner(&self, id: Uuid) -> Result<Option<String>> {
        self.data.owner(id).await
    }
}

#[tokio::test(start_paused = true)]
async fn rebalance_outage_suspends_claims_and_resets_readiness_after_recovery() {
    let data = Arc::new(MemoryStore::default());
    let (requests, mut rx) = mpsc::unbounded_channel();
    let coordinator = Arc::new(Coordinator {
        data: data.clone(),
        requests,
    });
    let mut scheduler = runner(data.clone())
        .with_dynamic_partitions(coordinator, 1, 1)
        .unwrap()
        .with_readiness_threshold(std::num::NonZeroU32::new(2).unwrap());
    let health = scheduler.health();
    let metrics = scheduler.metrics();
    let stop = CancellationToken::new();
    let done = stop.clone();
    let recovered = health.clone();
    scheduler.register("work", move |_| {
        assert!(recovered.is_ready());
        done.cancel();
        async { Ok(()) }
    });
    let running = tokio::spawn(scheduler.run(stop));
    timeout(SECOND * 2, async {
        rx.recv().await.unwrap().send(Ok(())).unwrap();
        // Each request is a barrier after the preceding refresh and poll cycle.
        let refresh = rx.recv().await.unwrap();
        assert!(health.is_ready());
        assert!(
            metrics
                .prometheus()
                .contains("schedlock_owned_partitions 1\n")
        );
        let job = Trigger::once("work", Utc::now() - SECOND);
        let id = job.id;
        data.insert(job).await.unwrap();
        refresh.send(Err(offline())).unwrap();
        let retry = rx.recv().await.unwrap();
        assert!(health.is_ready());
        assert!(
            metrics
                .prometheus()
                .contains("schedlock_owned_partitions 0\n")
        );
        retry.send(Err(offline())).unwrap();
        let recover = rx.recv().await.unwrap();
        assert!(!health.is_ready() && health.is_live());
        assert_eq!(data.get(id).await.unwrap().unwrap().state, State::Pending);
        recover.send(Ok(())).unwrap();
        running.await.unwrap().unwrap();
        assert_eq!(data.get(id).await.unwrap().unwrap().state, State::Completed);
        assert_eq!(data.history(id, 0, 10).await.unwrap().len(), 2);
        assert!(
            data.active_partition_owners("default")
                .await
                .unwrap()
                .is_empty()
        );
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn permanent_partition_failure_stops_the_scheduler() {
    let data = Arc::new(MemoryStore::default());
    let scheduler = runner(data.clone())
        .with_worker(Worker::new("worker", Route::new("undeclared", 0, 1).unwrap()).unwrap())
        .with_dynamic_partitions(data, 1, 1)
        .unwrap();
    let health = scheduler.health();
    let result = timeout(SECOND, scheduler.run(CancellationToken::new()))
        .await
        .unwrap();
    assert!(matches!(result, Err(SchedError::Invalid("unknown queue"))));
    assert!(!health.is_live() && !health.is_ready());
}
