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
                *self = Self::pending(trigger)?;
                event.scheduled_at = self.scheduled_at;
                EventKind::Rescheduled
            }
            Command::Replay if self.state == State::DeadLetter => {
                self.trigger.validate()?;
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
