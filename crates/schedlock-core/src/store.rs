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

#[derive(Debug)]
pub enum Update {
    Renew(Duration),
    Complete,
    Fail(String),
}

impl Record {
    /// # Errors
    /// Rejects invalid definitions before persistence.
    pub fn pending(trigger: Trigger) -> Result<Self> {
        let at = trigger.validate()?;
        Ok(Self {
            trigger,
            state: State::Pending,
            scheduled_at: at,
            available_at: at,
            resume_at: None,
            lease_id: None,
            locked_until: None,
            retries: 0,
            last_error: None,
        })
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
        match update {
            Update::Renew(ttl) => {
                self.locked_until = self.locked_until.max(Some(add(now, ttl)?));
                return Ok(());
            }
            Update::Complete => self.advance(self.resume_at),
            Update::Fail(error) => {
                let policy = &self.trigger.retry;
                if self.retries < policy.max_retries {
                    self.available_at = add(now, policy.delay(self.retries))?;
                    self.retries += 1;
                    self.state = State::Failed;
                } else {
                    self.state = State::DeadLetter;
                    self.resume_at = None;
                }
                // Keep the diagnostic within MariaDB TEXT and PostgreSQL text limits.
                self.last_error = Some(error.chars().filter(|c| *c != '\0').take(8192).collect());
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
    /// # Errors
    /// Propagates update errors, including LeaseLost.
    async fn fail_trigger(&self, lease: Lease, error: String) -> Result<()> {
        self.update(lease, Update::Fail(error)).await
    }
}

pub struct MemoryStore {
    rows: Mutex<HashMap<Uuid, Record>>,
    clock: Box<dyn Fn() -> Timestamp + Send + Sync>,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::with_clock(Utc::now)
    }
}

impl MemoryStore {
    pub fn with_clock(clock: impl Fn() -> Timestamp + Send + Sync + 'static) -> Self {
        Self {
            rows: Mutex::default(),
            clock: Box::new(clock),
        }
    }
}

#[async_trait]
impl JobStore for MemoryStore {
    async fn insert(&self, trigger: Trigger) -> Result<()> {
        let row = Record::pending(trigger)?;
        let mut rows = self.rows.lock().await;
        if rows.contains_key(&row.trigger.id) {
            return Err(SchedError::Duplicate);
        }
        rows.insert(row.trigger.id, row);
        Ok(())
    }

    async fn get(&self, id: Uuid) -> Result<Option<Record>> {
        Ok(self.rows.lock().await.get(&id).cloned())
    }

    async fn claim_due_triggers(&self, limit: u32, ttl: Duration) -> Result<Vec<Claim>> {
        let mut rows = self.rows.lock().await;
        let now = truncate((self.clock)());
        let mut due: Vec<_> = rows
            .values()
            .filter_map(|row| {
                row.due_at()
                    .filter(|at| *at <= now)
                    .map(|at| (at, row.trigger.id))
            })
            .collect();
        due.sort_unstable();
        let mut changed = Vec::new();
        let mut claims = Vec::new();
        for (_, id) in due.into_iter().take(limit as usize) {
            let mut row = rows[&id].clone();
            if let Some(claim) = row.claim(now, ttl)? {
                claims.push(claim);
            }
            changed.push((id, row));
        }
        rows.extend(changed);
        Ok(claims)
    }

    async fn update(&self, lease: Lease, update: Update) -> Result<()> {
        let mut rows = self.rows.lock().await;
        rows.get_mut(&lease.id).ok_or(SchedError::LeaseLost)?.apply(
            lease,
            truncate((self.clock)()),
            update,
        )
    }
}
