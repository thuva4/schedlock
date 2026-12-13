//! Control operations are separate from the worker interface so existing stores keep working.
use crate::*;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Control {
    #[default]
    Active,
    Paused,
    Cancelled,
}

impl Control {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "Active",
            Self::Paused => "Paused",
            Self::Cancelled => "Cancelled",
        }
    }
}

impl std::str::FromStr for Control {
    type Err = SchedError;
    fn from_str(value: &str) -> Result<Self> {
        match value {
            "Active" => Ok(Self::Active),
            "Paused" => Ok(Self::Paused),
            "Cancelled" => Ok(Self::Cancelled),
            _ => Err(SchedError::Invalid("invalid control state")),
        }
    }
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Command {
    Pause,
    Resume,
    Cancel,
    Reschedule(Schedule),
    Replay,
    Discard,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum EventKind {
    Claimed,
    Reclaimed,
    Skipped,
    Succeeded,
    Retry,
    DeadLetter,
    Quarantined,
    Paused,
    Resumed,
    Cancelled,
    Rescheduled,
    Replayed,
    Discarded,
}

/// Events contain no payload, lease token or handler error text.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Event {
    pub at: Timestamp,
    pub scheduled_at: Timestamp,
    pub retries: u32,
    pub kind: EventKind,
}

impl Event {
    pub fn new(at: Timestamp, scheduled_at: Timestamp, retries: u32, kind: EventKind) -> Self {
        Self {
            at,
            scheduled_at,
            retries,
            kind,
        }
    }
}

#[derive(Clone, Debug)]
pub struct HistoryEntry {
    pub sequence: i64,
    pub event: Event,
}

#[derive(Clone, Debug)]
pub struct Summary {
    pub id: Uuid,
    pub state: State,
    pub control: Control,
    pub scheduled_at: Timestamp,
}

/// Optional administrative interface. List and history use exclusive cursors.
/// Callers must authorise access before calling this interface.
#[async_trait]
pub trait AdminStore: JobStore {
    /// Use the clock that timestamps history and completions.
    /// # Errors
    /// Returns a store error when the clock is unavailable.
    async fn retention_time(&self) -> Result<Timestamp> {
        Ok(Utc::now())
    }

    /// # Errors
    /// Rejects missing IDs, invalid transitions, invalid schedules and store failures.
    async fn administer(&self, id: Uuid, command: Command) -> Result<()>;
    /// # Errors
    /// Returns an error for unreadable records or store failures.
    async fn list(
        &self,
        state: Option<State>,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Summary>>;
    /// # Errors
    /// Returns an error for unreadable events or store failures.
    async fn history(&self, id: Uuid, after: i64, limit: u32) -> Result<Vec<HistoryEntry>>;
    /// Delete at most 1,000 unregistered completed rows older than the cutoff.
    /// Preserve registration keys, active work, dead letters and history.
    /// # Errors
    /// Returns an error for unsupported backends or failed deletion.
    async fn purge_completed_before(&self, _before: Timestamp) -> Result<u64> {
        Err(SchedError::Invalid("completed retention unsupported"))
    }
    /// Delete up to 1,000 events older than the cutoff. Never deletes triggers.
    ///
    /// # Errors
    /// Returns an error if deletion fails.
    async fn prune_history(&self, before: Timestamp) -> Result<u64>;
    /// # Errors
    /// Propagates list errors.
    async fn dead_letters(&self, after: Option<Uuid>, limit: u32) -> Result<Vec<Summary>> {
        self.list(Some(State::DeadLetter), after, limit).await
    }
}

impl Record {
    /// Apply a control command while holding the same lock as a claim.
    ///
    /// # Errors
    /// Rejects invalid schedules and transitions without changing the record.
    pub fn administer(
        &mut self,
        control: &mut Control,
        command: Command,
        now: Timestamp,
    ) -> Result<Event> {
        let waiting = matches!(self.state, State::Pending | State::Failed);
        let mut event = Event::new(now, self.scheduled_at, self.retries, EventKind::Cancelled);
        event.kind = match command {
            Command::Pause if waiting && *control == Control::Active => {
                *control = Control::Paused;
                EventKind::Paused
            }
            Command::Resume if waiting && *control == Control::Paused => {
                *control = Control::Active;
                EventKind::Resumed
            }
            Command::Cancel if waiting || self.state == State::Running => {
                self.state = State::Completed;
                self.lease_id = None;
                self.locked_until = None;
                self.resume_at = None;
                *control = Control::Cancelled;
                EventKind::Cancelled
            }
            Command::Reschedule(schedule) if waiting => {
                let mut trigger = self.trigger.clone();
                trigger.schedule = schedule;
                *self = Self::pending_stored(trigger)?;
                event.scheduled_at = self.scheduled_at;
                EventKind::Rescheduled
            }
            Command::Replay if self.state == State::DeadLetter => {
                self.trigger.validate_stored()?;
                // Before 0002, exhausting retries cleared the frozen successor.
                // Only rebuild a missing one. A new dead letter keeps its original tick.
                if self.resume_at.is_none() {
                    let cutoff = if self.trigger.misfire == MisfirePolicy::CatchUpAll {
                        self.scheduled_at
                    } else {
                        now.max(self.scheduled_at)
                    };
                    self.resume_at = self.trigger.schedule.successor(self.scheduled_at, cutoff)?;
                }
                self.state = State::Failed;
                self.available_at = now;
                self.retries = 0;
                self.last_error = None;
                EventKind::Replayed
            }
            Command::Discard if self.state == State::DeadLetter => {
                self.state = State::Completed;
                self.resume_at = None;
                *control = Control::Cancelled;
                EventKind::Discarded
            }
            _ => return Err(SchedError::Invalid("command rejected in current state")),
        };
        Ok(event)
    }

    /// Used by stores after selecting a due row.
    ///
    /// # Errors
    /// Propagates invalid schedules and clock arithmetic.
    #[doc(hidden)]
    pub fn claim_event(
        &mut self,
        now: Timestamp,
        ttl: std::time::Duration,
    ) -> Result<(Option<Claim>, Event)> {
        let reclaim = self.state == State::Running;
        let mut event = Event::new(now, self.scheduled_at, self.retries, EventKind::Claimed);
        let claim = self.claim(now, ttl)?;
        if claim.is_none() {
            event.kind = EventKind::Skipped;
        } else if reclaim {
            event.kind = EventKind::Reclaimed;
        }
        Ok((claim, event))
    }

    /// Apply a fenced write and randomise retry delay within the configured range.
    ///
    /// # Errors
    /// Propagates stale lease or invalid duration errors.
    #[doc(hidden)]
    pub fn update_event(
        &mut self,
        lease: Lease,
        now: Timestamp,
        update: Update,
        jitter: Jitter,
    ) -> Result<Option<Event>> {
        let mut event = Event::new(now, self.scheduled_at, self.retries, EventKind::Succeeded);
        let renew = matches!(update, Update::Renew(_));
        self.apply(lease, now, update)?;
        if renew {
            return Ok(None);
        }
        if self.state == State::Failed {
            let delay = (self.available_at - now)
                .to_std()
                .map_err(SchedError::store)?;
            self.available_at = domain::add(now, jitter.sample(delay))?;
            event.kind = EventKind::Retry;
        } else if self.state == State::DeadLetter {
            event.kind = EventKind::DeadLetter;
        }
        Ok(Some(event))
    }
}

/// Equal jitter selects a uniform delay between half and all of the capped delay.
#[derive(Clone, Copy, Debug, Default)]
pub enum Jitter {
    None,
    #[default]
    Equal,
}

impl Jitter {
    pub(crate) fn sample(self, duration: std::time::Duration) -> std::time::Duration {
        match self {
            Self::None => duration,
            Self::Equal => {
                let us = duration.as_micros().clamp(1, u64::MAX as u128) as u64;
                std::time::Duration::from_micros(rand::random_range(us.div_ceil(2)..=us))
            }
        }
    }
}

/// Configuration for [`run_retention`] and [`run_retention_sweep`].
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct RetentionConfig {
    pub interval: std::time::Duration,
    pub completed_ttl: Option<std::time::Duration>,
    pub history_ttl: Option<std::time::Duration>,
    pub max_batches_per_sweep: u32,
    pub store_timeout: std::time::Duration,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            interval: std::time::Duration::from_secs(30),
            completed_ttl: Some(std::time::Duration::from_secs(7 * 86_400)),
            history_ttl: Some(std::time::Duration::from_secs(30 * 86_400)),
            max_batches_per_sweep: 100,
            store_timeout: std::time::Duration::from_secs(5),
        }
    }
}

impl RetentionConfig {
    #[must_use]
    pub fn with_interval(mut self, interval: std::time::Duration) -> Self {
        self.interval = interval;
        self
    }

    #[must_use]
    pub fn with_completed_ttl(mut self, ttl: Option<std::time::Duration>) -> Self {
        self.completed_ttl = ttl;
        self
    }

    #[must_use]
    pub fn with_history_ttl(mut self, ttl: Option<std::time::Duration>) -> Self {
        self.history_ttl = ttl;
        self
    }

    #[must_use]
    pub fn with_max_batches_per_sweep(mut self, batches: u32) -> Self {
        self.max_batches_per_sweep = batches;
        self
    }

    #[must_use]
    pub fn with_store_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.store_timeout = timeout;
        self
    }

    fn validate(&self) -> Result<()> {
        let now = tokio::time::Instant::now();
        if self.interval.is_zero()
            || now.checked_add(self.interval).is_none()
            || self.store_timeout.is_zero()
            || now.checked_add(self.store_timeout).is_none()
            || self.max_batches_per_sweep == 0
        {
            return Err(SchedError::Invalid("invalid retention schedule settings"));
        }
        for ttl in [self.completed_ttl, self.history_ttl].into_iter().flatten() {
            let delta = chrono::TimeDelta::from_std(ttl)
                .map_err(|_| SchedError::Invalid("retention TTL overflow"))?;
            if Utc::now().checked_sub_signed(delta).is_none() {
                return Err(SchedError::Invalid("retention TTL overflow"));
            }
        }
        Ok(())
    }
}

/// Counts removed during one [`run_retention_sweep`] pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetentionReport {
    pub triggers_purged: u64,
    pub history_pruned: u64,
}

/// Execute one bounded retention pass across completed triggers and history events.
///
/// # Errors
/// Rejects invalid configuration or store/timeout errors.
pub async fn run_retention_sweep(
    store: &dyn AdminStore,
    config: &RetentionConfig,
) -> Result<RetentionReport> {
    config.validate()?;
    let mut report = RetentionReport::default();
    let now = tokio::time::timeout(config.store_timeout, store.retention_time())
        .await
        .map_err(SchedError::store)??;
    if let Some(ttl) = config.completed_ttl {
        let delta = chrono::TimeDelta::from_std(ttl)
            .map_err(|_| SchedError::Invalid("retention TTL overflow"))?;
        let cutoff = domain::truncate(
            now.checked_sub_signed(delta)
                .ok_or(SchedError::Invalid("retention TTL overflow"))?,
        );
        for _ in 0..config.max_batches_per_sweep {
            let deleted =
                tokio::time::timeout(config.store_timeout, store.purge_completed_before(cutoff))
                    .await
                    .map_err(SchedError::store)??;
            report.triggers_purged += deleted;
            if deleted < 1000 {
                break;
            }
        }
    }
    if let Some(ttl) = config.history_ttl {
        let delta = chrono::TimeDelta::from_std(ttl)
            .map_err(|_| SchedError::Invalid("retention TTL overflow"))?;
        let cutoff = domain::truncate(
            now.checked_sub_signed(delta)
                .ok_or(SchedError::Invalid("retention TTL overflow"))?,
        );
        for _ in 0..config.max_batches_per_sweep {
            let pruned = tokio::time::timeout(config.store_timeout, store.prune_history(cutoff))
                .await
                .map_err(SchedError::store)??;
            report.history_pruned += pruned;
            if pruned < 1000 {
                break;
            }
        }
    }
    Ok(report)
}

/// Periodically run bounded retention sweeps until `stop` is cancelled.
///
/// # Errors
/// Rejects invalid retention configuration before starting. Store errors during
/// sweeps are logged and retried on the next jittered interval.
pub async fn run_retention(
    store: std::sync::Arc<dyn AdminStore>,
    config: RetentionConfig,
    stop: CancellationToken,
) -> Result<()> {
    config.validate()?;
    loop {
        let delay = Jitter::Equal.sample(config.interval);
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = tokio::time::sleep(delay) => {}
        }
        if stop.is_cancelled() {
            break;
        }
        if let Err(err) = run_retention_sweep(store.as_ref(), &config).await {
            tracing::warn!(code = err.diagnostic_code(), "retention sweep failed");
        }
    }
    Ok(())
}
