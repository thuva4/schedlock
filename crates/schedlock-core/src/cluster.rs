//! Coordination uses the store's transactions. Every replica can claim work.
use crate::*;
use async_trait::async_trait;
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

fn check_name(value: &str) -> Result<()> {
    if (1..=96).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        Ok(())
    } else {
        Err(SchedError::Invalid(
            "expected 1-96 ASCII letters, digits, dots, underscores or hyphens",
        ))
    }
}

/// A unique schedule identity across all pods, independent of generated trigger IDs.
#[derive(Clone, Debug)]
pub struct ScheduleKey(String);

impl ScheduleKey {
    /// # Errors
    /// Rejects malformed or empty name components.
    pub fn new(namespace: &str, job: &str, trigger: &str) -> Result<Self> {
        for part in [namespace, job, trigger] {
            check_name(part)?;
        }
        Ok(Self(format!("{namespace}/{job}/{trigger}")))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// On insert, revision is the minimum supported worker revision. On claim, it
/// is the highest revision this worker can process, including all older ones.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Route {
    queue: String,
    partition: u16,
    revision: u16,
}

impl Default for Route {
    fn default() -> Self {
        Self {
            queue: "default".into(),
            partition: 0,
            revision: 1,
        }
    }
}

impl Route {
    /// # Errors
    /// Rejects invalid queue names and revision zero.
    pub fn new(queue: &str, partition: u16, revision: u16) -> Result<Self> {
        check_name(queue)?;
        if revision == 0 {
            return Err(SchedError::Invalid("revision must be positive"));
        }
        Ok(Self {
            queue: queue.into(),
            partition,
            revision,
        })
    }

    pub fn queue(&self) -> &str {
        &self.queue
    }
    pub fn partition(&self) -> u16 {
        self.partition
    }
    pub fn revision(&self) -> u16 {
        self.revision
    }
}

/// A pod name is diagnostic. Only a fresh lease token authorizes writes.
#[derive(Clone, Debug)]
pub struct Worker {
    pub route: Route,
    name: String,
}

impl Default for Worker {
    fn default() -> Self {
        Self {
            route: Route::default(),
            name: Uuid::new_v4().to_string(),
        }
    }
}

impl Worker {
    /// # Errors
    /// Rejects invalid worker names. A Kubernetes pod UID fits this field.
    pub fn new(name: &str, route: Route) -> Result<Self> {
        check_name(name)?;
        Ok(Self {
            name: name.into(),
            route,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

/// Additional operations for queue-aware stores.
#[async_trait]
pub trait ClusterStore: AdminStore {
    /// Declare an immutable queue policy. Zero permits unlimited active leases.
    /// All partitions and revisions of this queue share the same limit.
    /// # Errors
    /// Returns an error for conflicting declarations or storage failures.
    async fn declare_queue(&self, route: &Route, max_active: u32) -> Result<()>;

    /// First registration wins. Repeating a key returns the stored ID without
    /// replacing its schedule, route or execution state.
    /// # Errors
    /// Rejects invalid triggers, unknown queues and storage failures.
    async fn register_once(
        &self,
        key: &ScheduleKey,
        route: &Route,
        trigger: Trigger,
    ) -> Result<Uuid>;

    /// Atomically enqueue a batch. Use multiple batches for large imports.
    /// # Errors
    /// Rejects unknown queues, duplicate IDs, invalid definitions or storage errors.
    async fn insert_batch(&self, route: &Route, triggers: Vec<Trigger>) -> Result<()>;

    /// The current unexpired lease owner, if any.
    /// # Errors
    /// Returns an error if the store cannot read the lease.
    async fn owner(&self, id: Uuid) -> Result<Option<String>>;
}

const HEALTH_STOPPED: u8 = 0;
const HEALTH_UNREADY: u8 = 1;
const HEALTH_READY: u8 = 2;
const HEALTH_DRAINING: u8 = 3;

/// Lifecycle of one scheduler. A database outage affects readiness only.
#[derive(Clone, Default)]
pub struct Health(Arc<AtomicU8>);

impl Health {
    pub fn is_live(&self) -> bool {
        self.0.load(Ordering::Acquire) != HEALTH_STOPPED
    }
    pub fn is_ready(&self) -> bool {
        self.0.load(Ordering::Acquire) == HEALTH_READY
    }
    pub(crate) fn start(&self) {
        self.0.store(HEALTH_UNREADY, Ordering::Release);
    }
    pub(crate) fn available(&self) {
        let _ = self.0.compare_exchange(
            HEALTH_UNREADY,
            HEALTH_READY,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub(crate) fn unavailable(&self) {
        // A cancelled worker may observe a store error after the scheduler exits.
        let _ = self.0.compare_exchange(
            HEALTH_READY,
            HEALTH_UNREADY,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub(crate) fn draining(&self) {
        self.0.store(HEALTH_DRAINING, Ordering::Release);
    }

    pub(crate) fn stopped(&self) {
        self.0.store(HEALTH_STOPPED, Ordering::Release);
    }
}

/// Optional durable handoff to a separate executor or broker publisher.
#[async_trait]
pub trait OutboxStore: ClusterStore {
    /// Advance the leased source and enqueue one independent delivery in the
    /// same transaction. The returned ID is stable across publication retries.
    /// # Errors
    /// Rejects stale leases, missing destination queues and failed transactions.
    async fn dispatch(&self, lease: Lease, destination: &Route) -> Result<Uuid>;
}

impl Record {
    /// Build the single occurrence for an outbox, retaining the source occurrence
    /// key and retry policy. Call before advancing the source.
    #[doc(hidden)]
    pub fn delivery(&self) -> Trigger {
        let mut message = Trigger::once(self.trigger.handler.clone(), self.scheduled_at).payload(
            serde_json::json!({"trigger_id":self.trigger.id,"payload":self.trigger.payload}),
        );
        message.retry = self.trigger.retry.clone();
        message
    }
}
