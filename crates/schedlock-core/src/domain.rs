use crate::{DateTime, Utc, Uuid};
use chrono::{Datelike, TimeDelta};
use croner::{
    CronError,
    parser::{CronParser, Seconds, Year},
};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use thiserror::Error;

pub const MAX_HANDLER_LEN: usize = 128;
pub const DEFAULT_MAX_PAYLOAD_BYTES: usize = 1024 * 1024;

pub type JobPayload = serde_json::Value;
pub type Result<T> = std::result::Result<T, SchedError>;
pub type Timestamp = DateTime<Utc>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Priority {
    Low,
    #[default]
    Normal,
    High,
    Critical,
}

impl Priority {
    #[doc(hidden)]
    pub const fn rank(self) -> i16 {
        match self {
            Self::Critical => 0,
            Self::High => 1,
            Self::Normal => 2,
            Self::Low => 3,
        }
    }
}

#[derive(Debug, Error)]
pub enum SchedError {
    #[error("invalid scheduler input: {0}")]
    Invalid(&'static str),
    #[error("cron: {0}")]
    Cron(#[from] CronError),
    #[error("lease expired or replaced")]
    LeaseLost,
    #[error("trigger already exists")]
    Duplicate,
    #[error("store: {0}")]
    Store(#[source] Box<dyn std::error::Error + Send + Sync>),
}

#[derive(Debug, Error)]
#[error("database error {code}")]
struct DatabaseFailure {
    code: String,
    retryable: bool,
    #[source]
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl SchedError {
    /// Preserve the driver error without including its message in scheduler logs.
    #[doc(hidden)]
    pub fn database(
        code: String,
        retryable: bool,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::store(DatabaseFailure {
            code,
            retryable,
            source: Box::new(source),
        })
    }

    pub fn diagnostic_code(&self) -> &str {
        match self {
            Self::Invalid(_) => "invalid",
            Self::Cron(_) => "cron",
            Self::LeaseLost => "lease_lost",
            Self::Duplicate => "duplicate",
            Self::Store(e) if e.is::<tokio::time::error::Elapsed>() => "timeout",
            Self::Store(e) => e
                .downcast_ref::<DatabaseFailure>()
                .map_or("store", |db| db.code.as_str()),
        }
    }

    pub fn store(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Store(Box::new(error))
    }

    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Store(e) if e.downcast_ref::<DatabaseFailure>().is_none_or(|db| db.retryable))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum MisfirePolicy {
    /// Collapse all due ticks into one invocation.
    #[default]
    FireOnceNow,
    /// Advance directly to the next future tick.
    SkipMissed,
    /// Claim each due tick in order, without overlapping occurrences.
    CatchUpAll,
}

const MAX_RETRY_CAP: Duration = Duration::from_secs(10 * 365 * 86_400);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RetryPolicy {
    /// Extra attempts after the initial invocation.
    pub max_retries: u32,
    pub base: Duration,
    pub cap: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 0,
            base: Duration::from_secs(1),
            cap: Duration::from_secs(60),
        }
    }
}

impl RetryPolicy {
    /// Set backoff bounds. Use `with_max_retries` to enable retries.
    pub fn exponential(base: Duration, cap: Duration) -> Self {
        Self {
            base,
            cap,
            ..Self::default()
        }
    }

    #[must_use]
    pub fn with_max_retries(mut self, count: u32) -> Self {
        self.max_retries = count;
        self
    }

    pub(crate) fn delay(&self, retries: u32) -> Duration {
        let multiplier = 1u128.checked_shl(retries).unwrap_or(u128::MAX);
        Duration::from_micros(
            self.base
                .as_micros()
                .saturating_mul(multiplier)
                .min(self.cap.as_micros()) as u64,
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Schedule {
    Once(Timestamp),
    Interval {
        first: Timestamp,
        every: Duration,
    },
    Cron {
        expression: String,
        after: Timestamp,
    },
}

/// Return the first UTC tick strictly after the supplied time, or None at exhaustion.
///
/// # Errors
/// Returns an error for malformed expressions or an invalid date.
pub fn next_cron_tick(expression: &str, after: Timestamp) -> Result<Option<Timestamp>> {
    let (zone, expression) = match expression.trim_start().strip_prefix("CRON_TZ=") {
        Some(rest) => {
            let (zone, expr) = rest
                .split_once(char::is_whitespace)
                .ok_or(SchedError::Invalid(
                    "expected time zone and cron expression",
                ))?;
            (Some(zone), expr.trim_start())
        }
        None => (None, expression),
    };
    let parser = match expression.split_whitespace().count() {
        5 => CronParser::builder()
            .seconds(Seconds::Disallowed)
            .year(Year::Disallowed),
        7 => CronParser::builder()
            .seconds(Seconds::Required)
            .year(Year::Required)
            .alternative_weekdays(true),
        _ => return Err(SchedError::Invalid("expected five or seven cron fields")),
    };
    let cron = parser.build().parse(expression)?;
    if let Some(name) = zone {
        let local = jiff::Timestamp::from_microsecond(after.timestamp_micros())
            .and_then(|t| t.in_tz(name))
            .map_err(|_| SchedError::Invalid("invalid IANA time zone or timestamp"))?;
        return match cron.find_next_occurrence(&local, false) {
            Ok(tick) => DateTime::from_timestamp_micros(tick.timestamp().as_microsecond())
                .filter(|t| *t > after)
                .map(Some)
                .ok_or(SchedError::Invalid("invalid zoned cron successor")),
            Err(CronError::TimeSearchLimitExceeded) => Ok(None),
            Err(e) => Err(e.into()),
        };
    }
    match cron.find_next_occurrence(&after, false) {
        Ok(t) => Ok(Some(t)),
        Err(CronError::TimeSearchLimitExceeded) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub(crate) fn micros(d: Duration) -> Result<i64> {
    if d.is_zero() || !d.subsec_nanos().is_multiple_of(1000) {
        return Err(SchedError::Invalid("expected positive whole microseconds"));
    }
    d.as_micros()
        .try_into()
        .map_err(|_| SchedError::Invalid("duration too large"))
}

pub(crate) fn truncate(t: Timestamp) -> Timestamp {
    DateTime::from_timestamp_micros(t.timestamp_micros()).unwrap()
}

pub(crate) fn add(t: Timestamp, d: Duration) -> Result<Timestamp> {
    t.checked_add_signed(TimeDelta::microseconds(micros(d)?))
        .filter(|t| t.year() <= 9999)
        .ok_or(SchedError::Invalid("timestamp overflow"))
}

impl Schedule {
    pub(crate) fn first(&self) -> Result<Timestamp> {
        let first = match self {
            Self::Once(t) => *t,
            Self::Interval { first, every } => {
                micros(*every)?;
                *first
            }
            Self::Cron { expression, after } => next_cron_tick(expression, *after)?
                .ok_or(SchedError::Invalid("cron has no future tick"))?,
        };
        if !(1000..=9999).contains(&first.year()) {
            return Err(SchedError::Invalid("timestamp outside supported range"));
        }
        Ok(truncate(first))
    }

    // Jump straight over gaps, even for microsecond intervals after long downtime.
    pub(crate) fn successor(
        &self,
        scheduled: Timestamp,
        cutoff: Timestamp,
    ) -> Result<Option<Timestamp>> {
        match self {
            Self::Once(_) => Ok(None),
            Self::Cron { expression, .. } => next_cron_tick(expression, cutoff),
            Self::Interval { every, .. } => {
                let step = micros(*every)?;
                let elapsed = cutoff.timestamp_micros() - scheduled.timestamp_micros();
                let remaining = step - elapsed % step;
                Ok(cutoff
                    .checked_add_signed(TimeDelta::microseconds(remaining))
                    .filter(|t| t.year() <= 9999))
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Trigger {
    pub id: Uuid,
    pub handler: String,
    pub payload: JobPayload,
    pub schedule: Schedule,
    pub misfire: MisfirePolicy,
    pub grace: Duration,
    pub retry: RetryPolicy,
    #[serde(default)]
    pub priority: Priority,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_context: Option<TraceCarrier>,
}

/// W3C traceparent and tracestate only. Baggage is never persisted.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceCarrier(std::collections::HashMap<String, String>);

#[cfg(feature = "opentelemetry")]
impl TraceCarrier {
    pub(crate) fn parent(&self) -> opentelemetry::Context {
        use opentelemetry::propagation::TextMapPropagator;
        opentelemetry_sdk::propagation::TraceContextPropagator::new()
            .extract_with_context(&opentelemetry::Context::new(), &self.0)
    }
}

impl Trigger {
    /// Capture the current producer span for this trigger, including outbox delivery.
    #[cfg(feature = "opentelemetry")]
    #[must_use]
    pub fn with_current_trace(mut self) -> Self {
        use opentelemetry::propagation::TextMapPropagator;
        let mut headers = std::collections::HashMap::new();
        opentelemetry_sdk::propagation::TraceContextPropagator::new().inject(&mut headers);
        self.trace_context = (!headers.is_empty()).then_some(TraceCarrier(headers));
        self
    }

    #[doc(hidden)]
    pub fn trace_context(&self) -> Option<TraceCarrier> {
        self.trace_context.clone()
    }

    pub fn new(handler: impl Into<String>, schedule: Schedule) -> Self {
        Self {
            id: Uuid::now_v7(),
            handler: handler.into(),
            payload: JobPayload::Null,
            schedule,
            misfire: MisfirePolicy::default(),
            grace: Duration::from_secs(1),
            retry: RetryPolicy::default(),
            priority: Priority::Normal,
            trace_context: None,
        }
    }

    pub fn once(handler: impl Into<String>, at: Timestamp) -> Self {
        Self::new(handler, Schedule::Once(at))
    }

    /// # Errors
    /// Returns an error if the delay is zero, imprecise or overflows.
    pub fn delayed(handler: impl Into<String>, base: Timestamp, delay: Duration) -> Result<Self> {
        Ok(Self::once(handler, add(base, delay)?))
    }

    pub fn interval(handler: impl Into<String>, first: Timestamp, every: Duration) -> Self {
        Self::new(handler, Schedule::Interval { first, every })
    }

    /// Interpret the expression in the supplied IANA time zone and store UTC instants.
    /// # Errors
    /// Rejects invalid zones, invalid expressions and exhausted schedules.
    pub fn cron_in_timezone(
        handler: impl Into<String>,
        expression: &str,
        zone: &str,
        after: Timestamp,
    ) -> Result<Self> {
        if zone.is_empty() || zone.contains(char::is_whitespace) {
            return Err(SchedError::Invalid("invalid IANA time zone"));
        }
        let trigger = Self::cron(handler, format!("CRON_TZ={zone} {expression}"), after);
        trigger.validate_definition()?;
        Ok(trigger)
    }

    pub fn cron(
        handler: impl Into<String>,
        expression: impl Into<String>,
        after: Timestamp,
    ) -> Self {
        Self::new(
            handler,
            Schedule::Cron {
                expression: expression.into(),
                after,
            },
        )
    }

    #[must_use]
    pub fn with_id(mut self, id: Uuid) -> Self {
        self.id = id;
        self
    }

    #[must_use]
    pub fn with_misfire(mut self, policy: MisfirePolicy) -> Self {
        self.misfire = policy;
        self
    }

    #[must_use]
    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    #[must_use]
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    #[must_use]
    pub fn payload(mut self, payload: impl Into<JobPayload>) -> Self {
        self.payload = payload.into();
        self
    }

    #[must_use]
    pub fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }

    /// # Errors
    /// Rejects invalid definitions, including corrupted persisted schedules.
    pub fn validate_definition(&self) -> Result<()> {
        self.validate().map(|_| ())
    }

    pub(crate) fn validate(&self) -> Result<Timestamp> {
        self.validate_payload(&self.payload)
    }

    // Only stored records and internally generated deliveries can use the
    // envelope allowance. Every producer entry point validates the full JSON.
    #[doc(hidden)]
    pub fn validate_stored(&self) -> Result<Timestamp> {
        if let Some(envelope) = self.payload.as_object()
            && envelope.len() == 2
            && let Some(id) = envelope.get("trigger_id").and_then(JobPayload::as_str)
            && id.len() == 36
            && Uuid::parse_str(id).is_ok()
            && let Some(payload) = envelope.get("payload")
        {
            return self.validate_payload(payload);
        }
        self.validate()
    }

    fn validate_payload(&self, payload: &JobPayload) -> Result<Timestamp> {
        if self.handler.trim().is_empty()
            || self.handler.len() > MAX_HANDLER_LEN
            || self.handler.contains('\0')
            || !payload_fits(payload)
            || self.retry.max_retries > i32::MAX as u32
            || self.retry.base > self.retry.cap
            || self.retry.cap > MAX_RETRY_CAP
        {
            return Err(SchedError::Invalid(
                "invalid handler, payload, or retry settings",
            ));
        }
        micros(self.retry.base)?;
        micros(self.retry.cap)?;
        self.schedule.first()
    }
}

fn payload_fits(value: &JobPayload) -> bool {
    // Count encoded bytes, including escapes, without allocating a second payload.
    struct Budget(usize);
    impl std::io::Write for Budget {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_sub(bytes.len())
                .ok_or(std::io::ErrorKind::InvalidData)?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    serde_json::to_writer(Budget(DEFAULT_MAX_PAYLOAD_BYTES), value).is_ok()
}
