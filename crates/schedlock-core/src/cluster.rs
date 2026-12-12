//! Coordination uses the store's transactions. Every replica can claim work.
use crate::*;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};
use std::time::Duration;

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
    partition_token: Option<Uuid>,
    pub(crate) excluded: Vec<String>,
    pub(crate) slots: HashMap<String, usize>,
}

impl Default for Worker {
    fn default() -> Self {
        Self {
            route: Route::default(),
            name: Uuid::new_v4().to_string(),
            partition_token: None,
            excluded: Vec::new(),
            slots: HashMap::new(),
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
            partition_token: None,
            excluded: Vec::new(),
            slots: HashMap::new(),
            route,
        })
    }

    /// Restrict claims to this dynamic assignment. Stores check under the claim lock.
    #[must_use]
    pub fn with_partition_token(mut self, token: Uuid) -> Self {
        self.partition_token = Some(token);
        self
    }

    /// Handlers currently at a concurrency, rate or circuit-breaker limit.
    /// Custom stores that implement claim_with_context must skip them before leasing.
    pub fn excluded_handlers(&self) -> &[String] {
        &self.excluded
    }

    /// Create a fresh admission check for one claim attempt. Call it once per
    /// candidate in priority order, before persisting a lease. Leave rejected
    /// candidates unchanged. Start over on transaction retry.
    pub fn handler_admission(&self) -> impl FnMut(&str) -> bool {
        let mut slots = self.slots.clone();
        move |name| match slots.get_mut(name) {
            None => true,
            Some(0) => false,
            Some(n) => {
                *n -= 1;
                true
            }
        }
    }

    pub fn partition_token(&self) -> Option<Uuid> {
        self.partition_token
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

/// Snapshot of all revisions for one queue partition, measured on the store clock.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct QueueStats {
    pub due: u64,
    pub dead_letters: u64,
    pub expired_leases: u64,
    pub oldest_due_age: Duration,
    route: Route,
}

impl QueueStats {
    #[doc(hidden)]
    pub fn new(
        route: &Route,
        due: u64,
        dead_letters: u64,
        expired_leases: u64,
        oldest_due_age: Duration,
    ) -> Self {
        Self {
            route: route.clone(),
            due,
            dead_letters,
            expired_leases,
            oldest_due_age,
        }
    }

    /// Expose a snapshot. Collect each partition once per scrape.
    pub fn prometheus(&self) -> String {
        let labels = format!(
            "queue=\"{}\",partition=\"{}\"",
            self.route.queue(),
            self.route.partition()
        );
        format!(
            "schedlock_due_jobs{{{labels}}} {}\nschedlock_dead_letters{{{labels}}} {}\nschedlock_expired_leases{{{labels}}} {}\nschedlock_oldest_due_seconds{{{labels}}} {}\n",
            self.due,
            self.dead_letters,
            self.expired_leases,
            self.oldest_due_age.as_secs_f64()
        )
    }
}

/// Additional operations for queue-aware stores.
#[async_trait]
pub trait ClusterStore: AdminStore {
    /// Sample queue depth, due age and expired leases outside the claim path.
    /// # Errors
    /// Propagates query errors. Custom stores may omit this capability.
    async fn queue_stats(&self, _route: &Route) -> Result<QueueStats> {
        Err(SchedError::Invalid("queue statistics unsupported"))
    }

    /// Look up a shared schedule without registering it.
    /// # Errors
    /// Propagates query errors. Custom stores may omit this capability.
    async fn get_by_key(&self, _key: &ScheduleKey) -> Result<Option<Uuid>> {
        Err(SchedError::Invalid("key lookup unsupported"))
    }

    /// List one queue partition across revisions, optionally filtered by handler.
    /// # Errors
    /// Propagates query errors. Custom stores may omit this capability.
    async fn list_queue(
        &self,
        _route: &Route,
        _handler: Option<&str>,
        _after: Option<Uuid>,
        _limit: u32,
    ) -> Result<Vec<Summary>> {
        Err(SchedError::Invalid("queue listing unsupported"))
    }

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
    /// Check a destination before claiming any source jobs.
    /// # Errors
    /// Returns an error for an undeclared destination or unavailable database.
    async fn validate_destination(&self, _destination: &Route) -> Result<()> {
        Ok(())
    }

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
        message.trace_context = self.trigger.trace_context.clone();
        message.priority = self.trigger.priority;
        message
    }
}

/// Active lease on a single queue partition held by a worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionLease {
    pub queue: String,
    pub partition: u16,
    pub token: Uuid,
}

/// Dynamic partition leasing and rebalancing across workers.
#[async_trait]
pub trait PartitionStore: ClusterStore {
    /// Acquire or renew a fair share of partitions `[0..partition_count)` for `owner`,
    /// capped at `max_partitions`.
    ///
    /// # Errors
    /// Rejects unknown queues, invalid partition counts, or store errors.
    async fn acquire_partitions(
        &self,
        queue: &str,
        owner: &str,
        partition_count: u16,
        max_partitions: u16,
        ttl: std::time::Duration,
    ) -> Result<Vec<PartitionLease>>;

    /// Release all partitions currently held by `owner` on `queue`.
    ///
    /// # Errors
    /// Returns a store error if the release fails.
    async fn release_partitions(&self, queue: &str, owner: &str) -> Result<()>;

    /// List active owners holding unexpired partition leases on `queue`.
    ///
    /// # Errors
    /// Returns a store error if reading leases fails.
    async fn active_partition_owners(&self, queue: &str) -> Result<Vec<String>>;
}

/// Pure fair-share partition rebalance algorithm shared across backends.
/// Returns `(held_with_tokens, released_by_owner)`.
#[doc(hidden)]
pub fn compute_partition_rebalance(
    existing: &[(u16, String, Uuid, Timestamp)],
    owner: &str,
    partition_count: u16,
    max_partitions: u16,
    now: Timestamp,
) -> (Vec<(u16, Uuid)>, Vec<u16>) {
    use std::collections::{BTreeMap, HashMap};

    let max_cap = max_partitions.min(partition_count) as usize;
    let mut active_by_part: BTreeMap<u16, (String, Uuid)> = BTreeMap::new();
    let mut by_owner: HashMap<String, Vec<u16>> = HashMap::new();
    let mut originally_mine = Vec::new();

    for &(part, ref holder, token, locked_until) in existing {
        if part >= partition_count {
            continue;
        }
        if holder == owner {
            originally_mine.push(part);
        }
        if locked_until > now {
            active_by_part.insert(part, (holder.clone(), token));
            by_owner.entry(holder.clone()).or_default().push(part);
        }
    }
    for parts in by_owner.values_mut() {
        parts.sort_unstable();
    }

    let mut my_parts: Vec<(u16, Uuid)> = by_owner
        .remove(owner)
        .unwrap_or_default()
        .into_iter()
        .map(|part| {
            let (_, token) = active_by_part.remove(&part).unwrap();
            (part, token)
        })
        .collect();
    if my_parts.len() > max_cap {
        my_parts.truncate(max_cap);
    }

    let total_owners = by_owner.len() + 1;
    let min_share = ((partition_count as usize) / total_owners).min(max_cap);
    let fair_share = (partition_count as usize)
        .div_ceil(total_owners)
        .min(max_cap);

    // Claim free or expired partitions up to fair_share.
    for part in 0..partition_count {
        if my_parts.len() >= fair_share {
            break;
        }
        if !active_by_part.contains_key(&part) && !my_parts.iter().any(|(p, _)| *p == part) {
            my_parts.push((part, Uuid::new_v4()));
        }
    }

    // Steal from overloaded owners if still under fair_share / min_share.
    let mut others: Vec<(String, Vec<u16>)> = by_owner.into_iter().collect();
    others.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then_with(|| a.0.cmp(&b.0)));

    for threshold in [fair_share, min_share] {
        let target = if threshold == fair_share {
            fair_share
        } else {
            min_share
        };
        while my_parts.len() < target {
            let mut stole = false;
            others.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then_with(|| a.0.cmp(&b.0)));
            for (_, parts) in &mut others {
                if parts.len() > threshold
                    && let Some(part) = parts.pop()
                {
                    my_parts.push((part, Uuid::new_v4()));
                    stole = true;
                    break;
                }
            }
            if !stole {
                break;
            }
        }
    }

    my_parts.sort_unstable_by_key(|(part, _)| *part);
    let released = originally_mine
        .into_iter()
        .filter(|part| !my_parts.iter().any(|(p, _)| p == part))
        .collect();
    (my_parts, released)
}

/// Optional push wakeup source to interrupt idle polling immediately when new jobs arrive.
#[async_trait]
pub trait Wakeup: Send + Sync + 'static {
    async fn notified(&self);
}

/// In-process [`Wakeup`] backed by `tokio::sync::Notify`.
#[derive(Clone, Default)]
pub struct ChannelWakeup(Arc<tokio::sync::Notify>);

impl ChannelWakeup {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn notify_one(&self) {
        self.0.notify_one();
    }

    pub fn notify_waiters(&self) {
        self.0.notify_waiters();
    }
}

#[async_trait]
impl Wakeup for ChannelWakeup {
    async fn notified(&self) {
        self.0.notified().await;
    }
}
