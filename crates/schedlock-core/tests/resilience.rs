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

#[path = "resilience/faults.rs"]
mod faults;
#[path = "resilience/handlers.rs"]
mod handlers;
#[path = "resilience/metrics.rs"]
mod metrics;
#[path = "resilience/partitions.rs"]
mod partitions;
#[path = "resilience/persistence.rs"]
mod persistence;
#[path = "resilience/retention.rs"]
mod retention;
#[path = "resilience/routing.rs"]
mod routing;
#[path = "resilience/shutdown.rs"]
mod shutdown;
