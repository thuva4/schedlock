use crate::{
    domain::{add, truncate},
    *,
};
use async_trait::async_trait;
use std::{collections::HashMap, time::Duration};
use tokio::sync::Mutex;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum State {
    Pending,
    Running,
    Failed,
    Completed,
    DeadLetter,
}

impl State {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::Running => "Running",
            Self::Failed => "Failed",
            Self::Completed => "Completed",
            Self::DeadLetter => "DeadLetter",
        }
    }
}

impl std::str::FromStr for State {
    type Err = SchedError;
    fn from_str(s: &str) -> Result<Self> {
        match s {
            "Pending" => Ok(Self::Pending),
            "Running" => Ok(Self::Running),
            "Failed" => Ok(Self::Failed),
            "Completed" => Ok(Self::Completed),
            "DeadLetter" => Ok(Self::DeadLetter),
            _ => Err(SchedError::Invalid("unknown trigger state")),
        }
    }
}

/// Snapshot of one durable row. Backends apply transitions under an exclusive row lock.
#[derive(Clone, Debug)]
pub struct Record {
    pub trigger: Trigger,
    pub state: State,
    pub scheduled_at: Timestamp,
    pub available_at: Timestamp,
    pub resume_at: Option<Timestamp>,
    pub lease_id: Option<Uuid>,
    pub locked_until: Option<Timestamp>,
    pub retries: u32,
    pub last_error: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Lease {
    pub id: Uuid,
    pub token: Uuid,
}

/// Use (id, scheduled_at) to deduplicate effects across retries and recovery.
#[derive(Clone, Debug)]
pub struct Job {
    pub id: Uuid,
    pub scheduled_at: Timestamp,
    pub handler: String,
    pub payload: JobPayload,
    pub retries: u32,
}

#[derive(Debug)]
pub struct Claim {
    pub job: Job,
    pub lease: Lease,
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Update {
    Renew(Duration),
    Complete,
    Fail(String),
    Permanent(String),
}

/// Payload-free state used by SQL backends for fenced success writes.
#[doc(hidden)]
pub struct LeaseState {
    pub id: Uuid,
    pub state: State,
    pub scheduled_at: Timestamp,
    pub available_at: Timestamp,
    pub resume_at: Option<Timestamp>,
    pub lease_id: Option<Uuid>,
    pub locked_until: Option<Timestamp>,
    pub retries: u32,
    pub last_error: Option<String>,
}

impl From<Record> for LeaseState {
    fn from(r: Record) -> Self {
        Self {
            id: r.trigger.id,
            state: r.state,
            scheduled_at: r.scheduled_at,
            available_at: r.available_at,
            resume_at: r.resume_at,
            lease_id: r.lease_id,
            locked_until: r.locked_until,
            retries: r.retries,
            last_error: r.last_error,
        }
    }
}

impl LeaseState {
    pub fn complete(&mut self, lease: Lease, now: Timestamp) -> Result<Event> {
        if self.state != State::Running
            || self.id != lease.id
            || self.lease_id != Some(lease.token)
            || self.locked_until.is_none_or(|t| t <= now)
        {
            return Err(SchedError::LeaseLost);
        }
        let event = Event::new(now, self.scheduled_at, self.retries, EventKind::Succeeded);
        self.lease_id = None;
        self.locked_until = None;
        if let Some(next) = self.resume_at.take() {
            self.scheduled_at = next;
            self.available_at = next;
            self.retries = 0;
            self.last_error = None;
            self.state = State::Pending;
        } else {
            self.state = State::Completed;
        }
        Ok(event)
    }
}

impl Record {
    /// # Errors
    /// Rejects invalid definitions before persistence.
    pub fn pending(trigger: Trigger) -> Result<Self> {
        let at = trigger.validate()?;
        Ok(Self::new_pending(trigger, at))
    }

    #[doc(hidden)]
    pub fn pending_delivery(&self) -> Result<Self> {
        Self::pending_stored(self.delivery())
    }

    pub(crate) fn pending_stored(trigger: Trigger) -> Result<Self> {
        let at = trigger.validate_stored()?;
        Ok(Self::new_pending(trigger, at))
    }

    fn new_pending(trigger: Trigger, at: Timestamp) -> Self {
        Self {
            trigger,
            state: State::Pending,
            scheduled_at: at,
            available_at: at,
            resume_at: None,
            lease_id: None,
            locked_until: None,
            retries: 0,
            last_error: None,
        }
    }

    fn advance(&mut self, next: Option<Timestamp>) {
        self.resume_at = None;
        if let Some(at) = next {
            self.scheduled_at = at;
            self.available_at = at;
            self.retries = 0;
            self.last_error = None;
            self.state = State::Pending;
        } else {
            self.state = State::Completed;
        }
    }

    fn due_at(&self) -> Option<Timestamp> {
        match self.state {
            State::Pending | State::Failed => Some(self.available_at),
            State::Running => self.locked_until,
            State::Completed | State::DeadLetter => None,
        }
    }

    /// Claim a due occurrence. A skipped occurrence changes the row but returns None.
    ///
    /// # Errors
    /// Returns an error on invalid timing or a corrupt schedule.
    pub fn claim(&mut self, now: Timestamp, ttl: Duration) -> Result<Option<Claim>> {
        if !self.due_at().is_some_and(|t| t <= now) {
            return Ok(None);
        }
        let expiry = add(now, ttl)?;
        if self.state == State::Pending {
            let late = (now - self.scheduled_at).to_std().unwrap_or_default() > self.trigger.grace;
            let collapse = late && self.trigger.misfire != MisfirePolicy::CatchUpAll;
            let cutoff = if collapse { now } else { self.scheduled_at };
            let next = self.trigger.schedule.successor(self.scheduled_at, cutoff)?;
            if late && self.trigger.misfire == MisfirePolicy::SkipMissed {
                self.advance(next);
                return Ok(None);
            }
            self.resume_at = next;
        }
        let lease = Lease {
            id: self.trigger.id,
            token: Uuid::new_v4(),
        };
        self.state = State::Running;
        self.lease_id = Some(lease.token);
        self.locked_until = Some(expiry);
        Ok(Some(Claim {
            lease,
            job: Job {
                id: lease.id,
                scheduled_at: self.scheduled_at,
                handler: self.trigger.handler.clone(),
                payload: self.trigger.payload.clone(),
                retries: self.retries,
            },
        }))
    }

    /// # Errors
    /// Rejects stale or expired leases and invalid time arithmetic.
    pub fn apply(&mut self, lease: Lease, now: Timestamp, update: Update) -> Result<()> {
        if self.state != State::Running
            || self.trigger.id != lease.id
            || self.lease_id != Some(lease.token)
            || self.locked_until.is_none_or(|t| t <= now)
        {
            return Err(SchedError::LeaseLost);
        }
        let permanent = matches!(update, Update::Permanent(_));
        match update {
            Update::Renew(ttl) => {
                self.locked_until = self.locked_until.max(Some(add(now, ttl)?));
                return Ok(());
            }
            Update::Complete => self.advance(self.resume_at),
            Update::Fail(error) | Update::Permanent(error) => {
                let policy = &self.trigger.retry;
                let mut overflowed = false;
                if !permanent && self.retries < policy.max_retries {
                    if let Ok(next_at) = add(now, policy.delay(self.retries)) {
                        self.available_at = next_at;
                        self.retries += 1;
                        self.state = State::Failed;
                    } else {
                        overflowed = true;
                        self.state = State::DeadLetter;
                    }
                } else {
                    self.state = State::DeadLetter;
                    // Preserve the successor for a later administrative replay.
                }
                let diagnostic = if overflowed {
                    format!("retry backoff timestamp overflow: {error}")
                } else {
                    error
                };
                // Keep the diagnostic within MariaDB TEXT and PostgreSQL text limits.
                self.last_error = Some(
                    diagnostic
                        .chars()
                        .filter(|c| *c != '\0')
                        .take(8192)
                        .collect(),
                );
            }
        }
        self.lease_id = None;
        self.locked_until = None;
        Ok(())
    }
}

/// All operations are atomic. Store errors preserve their underlying source.
/// Implementations must check lease ownership and expiry under the same lock as the write.
#[async_trait]
pub trait JobStore: Send + Sync + 'static {
    /// # Errors
    /// Rejects invalid triggers, duplicate IDs and storage failures.
    async fn insert(&self, trigger: Trigger) -> Result<()>;
    /// # Errors
    /// Returns an error if the record cannot be read.
    async fn get(&self, id: Uuid) -> Result<Option<Record>>;
    /// # Errors
    /// Returns an error on invalid timing or a failed transaction.
    async fn claim_due_triggers(&self, limit: u32, ttl: Duration) -> Result<Vec<Claim>>;
    /// Suggest a sleep after an empty sweep with push wakeups enabled. Workers
    /// share a queue and revision. Use the store clock, return `fallback` for
    /// an empty queue and zero for overdue work or unsupported lookups. Zero
    /// selects adaptive polling so locked or throttled jobs cannot cause a spin.
    /// # Errors
    /// Return storage errors. The scheduler can still poll without this hint.
    async fn idle_delay(&self, _workers: &[Worker], _fallback: Duration) -> Result<Duration> {
        Ok(Duration::ZERO)
    }
    /// The default implementation supports only the default route.
    /// # Errors
    /// Rejects unsupported routes and propagates claim errors.
    async fn claim_for(&self, worker: &Worker, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        if worker.route != Route::default() {
            return Err(SchedError::Invalid("store does not support routing"));
        }
        self.claim_due_triggers(limit, ttl).await
    }
    /// Opt in only if the store honors both [Worker::excluded_handlers]
    /// and [Worker::handler_admission] for every claim attempt.
    fn supports_handler_batches(&self) -> bool {
        false
    }
    /// Return claimed work with any persisted producer context.
    /// # Errors
    /// Propagates claim errors.
    async fn claim_with_context(
        &self,
        worker: &Worker,
        limit: u32,
        ttl: Duration,
    ) -> Result<Vec<(Claim, Option<TraceCarrier>)>> {
        // Without handler filtering, wait for local gates to reopen
        // instead of claiming work that cannot start.
        if !worker.excluded_handlers().is_empty() {
            return Ok(Vec::new());
        }
        Ok(self
            .claim_for(worker, limit, ttl)
            .await?
            .into_iter()
            .map(|c| (c, None))
            .collect())
    }
    /// # Errors
    /// Returns LeaseLost on stale writes, or a storage or timing error.
    async fn update(&self, lease: Lease, update: Update) -> Result<()>;
    /// # Errors
    /// Propagates update errors, including LeaseLost.
    async fn extend_lease(&self, lease: Lease, ttl: Duration) -> Result<()> {
        self.update(lease, Update::Renew(ttl)).await
    }
    /// # Errors
    /// Propagates update errors, including LeaseLost.
    async fn complete_trigger(&self, lease: Lease) -> Result<()> {
        self.update(lease, Update::Complete).await
    }
    /// Return one fenced result per lease in request order. SQL stores commit
    /// the valid rows together. Custom stores can use the sequential fallback.
    /// # Errors
    /// Returns transaction errors or per-lease errors.
    async fn complete_batch(&self, leases: &[Lease]) -> Result<Vec<Result<()>>> {
        let mut outcomes = Vec::with_capacity(leases.len());
        for &lease in leases {
            outcomes.push(self.complete_trigger(lease).await);
        }
        Ok(outcomes)
    }
    /// # Errors
    /// Propagates update errors, including LeaseLost.
    async fn fail_trigger(&self, lease: Lease, error: String) -> Result<()> {
        self.update(lease, Update::Fail(error)).await
    }
}

/// Validate batch parameters before classifying any per-row scheduling errors.
#[doc(hidden)]
pub fn validate_claim(now: Timestamp, ttl: Duration) -> Result<()> {
    add(now, ttl).map(|_| ())
}

#[derive(Default)]
struct MemoryData {
    rows: HashMap<Uuid, (Record, Control)>,
    events: std::collections::BTreeMap<i64, (Uuid, Event)>,
    sequence: i64,
    queues: HashMap<String, u32>,
    registrations: HashMap<String, Uuid>,
    routes: HashMap<Uuid, Route>,
    owners: HashMap<Uuid, String>,
    completed: HashMap<Uuid, Timestamp>,
    partitions: HashMap<(String, u16), (String, Uuid, Timestamp)>,
}

impl MemoryData {
    fn log(&mut self, id: Uuid, event: Event, record_history: bool) {
        if self.rows[&id].0.state == State::Completed {
            self.completed.insert(id, event.at);
        }
        if record_history {
            self.sequence += 1;
            self.events.insert(self.sequence, (id, event));
        }
    }
}

pub struct MemoryStore {
    data: Mutex<MemoryData>,
    clock: Box<dyn Fn() -> Timestamp + Send + Sync>,
    jitter: Jitter,
    history: bool,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::with_clock(Utc::now)
    }
}

impl MemoryStore {
    pub fn with_clock(clock: impl Fn() -> Timestamp + Send + Sync + 'static) -> Self {
        Self {
            data: Mutex::new(MemoryData {
                queues: HashMap::from([("default".into(), 0)]),
                ..MemoryData::default()
            }),
            clock: Box::new(clock),
            jitter: Jitter::default(),
            history: true,
        }
    }

    #[must_use]
    pub fn with_retry_jitter(mut self, jitter: Jitter) -> Self {
        self.jitter = jitter;
        self
    }

    #[must_use]
    pub fn with_history(mut self, enabled: bool) -> Self {
        self.history = enabled;
        self
    }
}

#[async_trait]
impl JobStore for MemoryStore {
    async fn idle_delay(&self, workers: &[Worker], fallback: Duration) -> Result<Duration> {
        let data = self.data.lock().await;
        let now = truncate((self.clock)());
        let next = data
            .rows
            .values()
            .filter_map(|(row, control)| {
                let due = row.due_at()?;
                let route = &data.routes[&row.trigger.id];
                (*control == Control::Active
                    && workers.iter().any(|worker| {
                        worker.route.queue() == route.queue()
                            && worker.route.partition() == route.partition()
                            && worker.route.revision() >= route.revision()
                    }))
                .then_some(due)
            })
            .min();
        Ok(next.map_or(fallback, |at| {
            (at - now).to_std().unwrap_or_default().min(fallback)
        }))
    }

    fn supports_handler_batches(&self) -> bool {
        true
    }

    async fn insert(&self, trigger: Trigger) -> Result<()> {
        let row = Record::pending(trigger)?;
        let mut data = self.data.lock().await;
        if data.rows.contains_key(&row.trigger.id) {
            return Err(SchedError::Duplicate);
        }
        data.routes.insert(row.trigger.id, Route::default());
        data.rows.insert(row.trigger.id, (row, Control::Active));
        Ok(())
    }

    async fn get(&self, id: Uuid) -> Result<Option<Record>> {
        Ok(self.data.lock().await.rows.get(&id).map(|(r, _)| r.clone()))
    }

    async fn claim_due_triggers(&self, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        self.claim_for(&Worker::default(), limit, ttl).await
    }

    async fn claim_for(&self, worker: &Worker, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        Ok(self
            .claim_with_context(worker, limit, ttl)
            .await?
            .into_iter()
            .map(|(claim, _)| claim)
            .collect())
    }

    async fn claim_with_context(
        &self,
        worker: &Worker,
        limit: u32,
        ttl: Duration,
    ) -> Result<Vec<(Claim, Option<TraceCarrier>)>> {
        let mut data = self.data.lock().await;
        let now = truncate((self.clock)());
        validate_claim(now, ttl)?;
        let route = &worker.route;
        if let Some(token) = worker.partition_token()
            && !data
                .partitions
                .get(&(route.queue().to_owned(), route.partition()))
                .is_some_and(|(owner, current, until)| {
                    owner == worker.name() && *current == token && *until > now
                })
        {
            return Err(SchedError::LeaseLost);
        }
        let cap = *data
            .queues
            .get(route.queue())
            .ok_or(SchedError::Invalid("unknown queue"))?;
        let limit = if cap == 0 {
            limit
        } else {
            let active = data
                .rows
                .values()
                .filter(|(row, _)| {
                    data.routes[&row.trigger.id].queue() == route.queue()
                        && row.locked_until.is_some_and(|until| until > now)
                })
                .count();
            limit.min(cap.saturating_sub(active as u32))
        };
        let mut due: Vec<_> = data
            .rows
            .values()
            .filter(|(row, control)| {
                let task = &data.routes[&row.trigger.id];
                *control == Control::Active
                    && task.queue() == route.queue()
                    && task.partition() == route.partition()
                    && task.revision() <= route.revision()
                    && !worker.excluded_handlers().contains(&row.trigger.handler)
            })
            .filter_map(|(row, _)| {
                row.due_at()
                    .filter(|t| *t <= now)
                    .map(|t| (row.trigger.priority.rank(), t, row.trigger.id))
            })
            .collect();
        due.sort_unstable();
        let mut claims = Vec::new();
        let mut admit = worker.handler_admission();
        for (_, _, id) in due.into_iter().take(limit as usize) {
            let row = &mut data.rows.get_mut(&id).unwrap().0;
            if !admit(&row.trigger.handler) {
                continue;
            }
            let event = match row.claim_event(now, ttl) {
                Ok((claim, event)) => {
                    claims.extend(claim.map(|c| (c, row.trigger.trace_context())));
                    event
                }
                Err(_) => {
                    row.state = State::DeadLetter;
                    row.lease_id = None;
                    row.locked_until = None;
                    row.last_error = Some("invalid stored schedule".into());
                    Event::new(now, row.scheduled_at, row.retries, EventKind::Quarantined)
                }
            };
            if row.lease_id.is_some() {
                data.owners.insert(id, worker.name().into());
            } else {
                data.owners.remove(&id);
            }
            data.log(id, event, self.history);
        }
        Ok(claims)
    }

    async fn update(&self, lease: Lease, update: Update) -> Result<()> {
        let mut data = self.data.lock().await;
        let row = &mut data.rows.get_mut(&lease.id).ok_or(SchedError::LeaseLost)?.0;
        if let Some(event) =
            row.update_event(lease, truncate((self.clock)()), update, self.jitter)?
        {
            data.owners.remove(&lease.id);
            data.log(lease.id, event, self.history);
        }
        Ok(())
    }
}

#[async_trait]
impl AdminStore for MemoryStore {
    async fn retention_time(&self) -> Result<Timestamp> {
        Ok(truncate((self.clock)()))
    }

    async fn administer(&self, id: Uuid, command: Command) -> Result<()> {
        let mut data = self.data.lock().await;
        let (row, control) = data
            .rows
            .get_mut(&id)
            .ok_or(SchedError::Invalid("unknown trigger"))?;
        let event = row.administer(control, command, truncate((self.clock)()))?;
        if row.lease_id.is_none() {
            data.owners.remove(&id);
        }
        data.log(id, event, self.history);
        Ok(())
    }

    async fn list(
        &self,
        state: Option<State>,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Summary>> {
        let data = self.data.lock().await;
        let mut rows: Vec<_> = data
            .rows
            .iter()
            .filter_map(|(&id, (row, control))| {
                (after.is_none_or(|cursor| id > cursor) && state.is_none_or(|s| s == row.state))
                    .then_some(Summary {
                        id,
                        state: row.state,
                        control: *control,
                        scheduled_at: row.scheduled_at,
                    })
            })
            .collect();
        rows.sort_unstable_by_key(|r| r.id);
        rows.truncate(limit.min(1000) as usize);
        Ok(rows)
    }

    async fn history(&self, id: Uuid, after: i64, limit: u32) -> Result<Vec<HistoryEntry>> {
        use std::ops::Bound::{Excluded, Unbounded};
        Ok(self
            .data
            .lock()
            .await
            .events
            .range((Excluded(after), Unbounded))
            .filter(|(_, (key, _))| *key == id)
            .take(limit.min(1000) as usize)
            .map(|(&sequence, (_, event))| HistoryEntry {
                sequence,
                event: event.clone(),
            })
            .collect())
    }

    async fn purge_completed_before(&self, before: Timestamp) -> Result<u64> {
        let mut data = self.data.lock().await;
        let protected: std::collections::HashSet<_> =
            data.registrations.values().copied().collect();
        let mut expired: Vec<_> = data
            .completed
            .iter()
            .filter_map(|(&id, &at)| (at < before && !protected.contains(&id)).then_some((at, id)))
            .collect();
        expired.sort_unstable();
        expired.truncate(1000);
        for (_, id) in &expired {
            data.rows.remove(id);
            data.routes.remove(id);
            data.completed.remove(id);
            data.owners.remove(id);
        }
        Ok(expired.len() as u64)
    }

    async fn prune_history(&self, before: Timestamp) -> Result<u64> {
        let mut data = self.data.lock().await;
        let ids: Vec<_> = data
            .events
            .iter()
            .filter(|(_, (_, e))| e.at < before)
            .take(1000)
            .map(|(&key, _)| key)
            .collect();
        for key in &ids {
            data.events.remove(key);
        }
        Ok(ids.len() as u64)
    }
}

#[async_trait]
impl ClusterStore for MemoryStore {
    async fn get_by_key(&self, key: &ScheduleKey) -> Result<Option<Uuid>> {
        Ok(self
            .data
            .lock()
            .await
            .registrations
            .get(key.as_str())
            .copied())
    }

    async fn queue_stats(&self, route: &Route) -> Result<QueueStats> {
        let data = self.data.lock().await;
        let now = truncate((self.clock)());
        let mut stats = QueueStats::new(route, 0, 0, 0, Duration::ZERO);
        for (id, (row, control)) in &data.rows {
            let r = &data.routes[id];
            if r.queue() != route.queue() || r.partition() != route.partition() {
                continue;
            }
            stats.dead_letters += u64::from(row.state == State::DeadLetter);
            stats.expired_leases += u64::from(row.locked_until.is_some_and(|until| until <= now));
            if *control == Control::Active
                && let Some(due) = row.due_at().filter(|due| *due <= now)
            {
                stats.due += 1;
                stats.oldest_due_age = stats
                    .oldest_due_age
                    .max((now - due).to_std().unwrap_or_default());
            }
        }
        Ok(stats)
    }

    async fn list_queue(
        &self,
        route: &Route,
        handler: Option<&str>,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Summary>> {
        let data = self.data.lock().await;
        let mut entries = Vec::new();
        for (&id, (row, control)) in &data.rows {
            let r = &data.routes[&id];
            if r.queue() == route.queue()
                && r.partition() == route.partition()
                && handler.is_none_or(|h| h == row.trigger.handler)
                && after.is_none_or(|cursor| id > cursor)
            {
                entries.push(Summary {
                    id,
                    control: *control,
                    state: row.state,
                    scheduled_at: row.scheduled_at,
                });
            }
        }
        entries.sort_unstable_by_key(|e| e.id);
        entries.truncate(limit.min(1000) as usize);
        Ok(entries)
    }

    async fn declare_queue(&self, route: &Route, max_active: u32) -> Result<()> {
        let mut data = self.data.lock().await;
        if *data
            .queues
            .entry(route.queue().into())
            .or_insert(max_active)
            != max_active
        {
            return Err(SchedError::Invalid("queue policy mismatch"));
        }
        Ok(())
    }

    async fn register_once(
        &self,
        key: &ScheduleKey,
        route: &Route,
        trigger: Trigger,
    ) -> Result<Uuid> {
        let row = Record::pending(trigger)?;
        let mut data = self.data.lock().await;
        if let Some(id) = data.registrations.get(key.as_str()) {
            return Ok(*id);
        }
        let id = row.trigger.id;
        data.insert_rows(route, vec![row])?;
        data.registrations.insert(key.as_str().into(), id);
        Ok(id)
    }

    async fn insert_batch(&self, route: &Route, triggers: Vec<Trigger>) -> Result<()> {
        let rows = triggers
            .into_iter()
            .map(Record::pending)
            .collect::<Result<_>>()?;
        self.data.lock().await.insert_rows(route, rows)
    }

    async fn owner(&self, id: Uuid) -> Result<Option<String>> {
        let data = self.data.lock().await;
        Ok(data
            .owners
            .get(&id)
            .filter(|_| {
                data.rows[&id]
                    .0
                    .locked_until
                    .is_some_and(|until| until > (self.clock)())
            })
            .cloned())
    }
}

impl MemoryData {
    fn insert_rows(&mut self, route: &Route, rows: Vec<Record>) -> Result<()> {
        if !self.queues.contains_key(route.queue()) {
            return Err(SchedError::Invalid("unknown queue"));
        }
        let mut ids = std::collections::HashSet::new();
        for row in &rows {
            if self.rows.contains_key(&row.trigger.id) || !ids.insert(row.trigger.id) {
                return Err(SchedError::Duplicate);
            }
        }
        for row in rows {
            self.routes.insert(row.trigger.id, route.clone());
            self.rows.insert(row.trigger.id, (row, Control::Active));
        }
        Ok(())
    }
}

#[async_trait]
impl OutboxStore for MemoryStore {
    async fn validate_destination(&self, destination: &Route) -> Result<()> {
        if !self
            .data
            .lock()
            .await
            .queues
            .contains_key(destination.queue())
        {
            return Err(SchedError::Invalid("unknown queue"));
        }
        Ok(())
    }

    async fn dispatch(&self, lease: Lease, destination: &Route) -> Result<Uuid> {
        let mut data = self.data.lock().await;
        let mut row = data
            .rows
            .get(&lease.id)
            .ok_or(SchedError::LeaseLost)?
            .0
            .clone();
        let delivery = row.pending_delivery()?;
        let id = delivery.trigger.id;
        let event = row
            .update_event(
                lease,
                truncate((self.clock)()),
                Update::Complete,
                self.jitter,
            )?
            .ok_or(SchedError::LeaseLost)?;
        data.insert_rows(destination, vec![delivery])?;
        data.rows.get_mut(&lease.id).unwrap().0 = row;
        data.owners.remove(&lease.id);
        data.log(lease.id, event, self.history);
        Ok(id)
    }
}

#[async_trait]
impl PartitionStore for MemoryStore {
    async fn acquire_partitions(
        &self,
        queue: &str,
        owner: &str,
        partition_count: u16,
        max_partitions: u16,
        ttl: Duration,
    ) -> Result<Vec<PartitionLease>> {
        if partition_count == 0 || max_partitions == 0 {
            return Err(SchedError::Invalid(
                "partition_count and max_partitions must be positive",
            ));
        }
        let mut data = self.data.lock().await;
        if !data.queues.contains_key(queue) {
            return Err(SchedError::Invalid("unknown queue"));
        }
        let now = truncate((self.clock)());
        let expiry = add(now, ttl)?;
        let existing: Vec<(u16, String, Uuid, Timestamp)> = data
            .partitions
            .iter()
            .filter_map(|((q, part), (holder, token, until))| {
                (q == queue).then_some((*part, holder.clone(), *token, *until))
            })
            .collect();
        let (held, released) =
            compute_partition_rebalance(&existing, owner, partition_count, max_partitions, now);
        for part in released {
            data.partitions.remove(&(queue.to_owned(), part));
        }
        let mut leases = Vec::with_capacity(held.len());
        for (part, token) in held {
            data.partitions
                .insert((queue.to_owned(), part), (owner.to_owned(), token, expiry));
            leases.push(PartitionLease {
                queue: queue.to_owned(),
                partition: part,
                token,
            });
        }
        Ok(leases)
    }

    async fn release_partitions(&self, queue: &str, owner: &str) -> Result<()> {
        let mut data = self.data.lock().await;
        data.partitions
            .retain(|(q, _), (holder, _, _)| q != queue || holder != owner);
        Ok(())
    }

    async fn active_partition_owners(&self, queue: &str) -> Result<Vec<String>> {
        let data = self.data.lock().await;
        let now = truncate((self.clock)());
        let mut owners: Vec<String> = data
            .partitions
            .iter()
            .filter_map(|((q, _), (holder, _, until))| {
                (q == queue && *until > now).then_some(holder.clone())
            })
            .collect();
        owners.sort();
        owners.dedup();
        Ok(owners)
    }
}
