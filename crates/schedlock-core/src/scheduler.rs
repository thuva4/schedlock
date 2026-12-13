mod completion;
use crate::*;
use completion::{CompletionSender, persist};
#[cfg(feature = "opentelemetry")]
use opentelemetry::{
    Context, KeyValue, global,
    trace::{FutureExt, Status, TraceContextExt, Tracer},
};
use std::{collections::HashMap, future::Future, pin::Pin, sync::Arc, time::Duration};
use tokio::{
    task::JoinSet,
    time::{Instant, sleep_until},
};
use tracing::{Instrument, error, info_span, warn};

/// A handler can stop retrying a permanently invalid occurrence.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum JobError {
    Transient(String),
    Permanent(String),
}

/// Convert ordinary errors with `?`. Map invalid input explicitly to Permanent.
/// Persist only diagnostic messages that are safe to store.
impl<E: std::error::Error> From<E> for JobError {
    fn from(error: E) -> Self {
        Self::Transient(error.to_string())
    }
}

pub type JobResult = std::result::Result<(), JobError>;

/// The child tokens signal shutdown, lease revocation, or end-of-attempt cancellation.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct JobContext {
    pub job: Job,
    pub cancellation: CancellationToken,
    pub shutdown: CancellationToken,
    pub lease_lost: CancellationToken,
}

type Handler =
    Arc<dyn Fn(JobContext) -> Pin<Box<dyn Future<Output = JobResult> + Send>> + Send + Sync>;

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub concurrency: u32,
    pub poll_interval: Duration,
    pub lease_duration: Duration,
    pub heartbeat_interval: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            concurrency: 8,
            poll_interval: Duration::from_millis(250),
            lease_duration: Duration::from_secs(30),
            heartbeat_interval: Duration::from_secs(10),
        }
    }
}

/// Bounds on work and storage access. Equal jitter applies to poll backoff.
#[derive(Clone, Copy, Debug)]
pub struct Resilience {
    pub execution_timeout: Duration,
    pub store_timeout: Duration,
    pub max_poll_backoff: Duration,
}

impl Default for Resilience {
    fn default() -> Self {
        Self {
            execution_timeout: Duration::from_secs(300),
            store_timeout: Duration::from_secs(5),
            max_poll_backoff: Duration::from_secs(30),
        }
    }
}

/// Build a scheduler with validated timing and capacity.
#[must_use]
pub struct SchedulerBuilder {
    store: Arc<dyn JobStore>,
    config: Config,
}

impl SchedulerBuilder {
    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }

    pub fn concurrency(mut self, limit: u32) -> Self {
        self.config.concurrency = limit;
        self
    }

    /// # Errors
    /// Rejects invalid timing and capacity.
    pub fn build(self) -> Result<Scheduler> {
        Scheduler::new(self.store, self.config)
    }
}

struct DynamicPartitions {
    store: Arc<dyn PartitionStore>,
    partition_count: u16,
    max_partitions: u16,
}

/// A replica with a bounded number of concurrent handlers.
///
/// # Examples
/// ```
/// use schedlock_core::*;
/// use std::sync::Arc;
/// let mut scheduler = Scheduler::new(Arc::new(MemoryStore::default()), Config::default())?;
/// scheduler.register("log", |job| async move {
///     println!("{}", job.id);
///     Ok(())
/// });
/// # Ok::<(), SchedError>(())
/// ```
pub struct Scheduler {
    store: Arc<dyn JobStore>,
    config: Config,
    handlers: HashMap<String, Handler>,
    gates: HashMap<String, Arc<HandlerGate>>,
    strict_handlers: bool,
    resilience: Resilience,
    cancellation_grace: Duration,
    drain_timeout: Option<Duration>,
    write_timeout: Duration,
    metrics: Metrics,
    worker: Worker,
    batch: bool,
    outbox: Option<Outbox>,
    wakeup: Option<Arc<dyn Wakeup>>,
    dynamic_partitions: Option<DynamicPartitions>,
}

impl Scheduler {
    pub fn builder(store: Arc<dyn JobStore>) -> SchedulerBuilder {
        SchedulerBuilder {
            store,
            config: Config::default(),
        }
    }

    /// # Errors
    /// Rejects zero capacity, invalid timing and heartbeats at or beyond expiry.
    pub fn new(store: Arc<dyn JobStore>, config: Config) -> Result<Self> {
        if config.concurrency == 0
            || config.poll_interval.is_zero()
            || Instant::now().checked_add(config.poll_interval).is_none()
            || config.heartbeat_interval.is_zero()
            || config.heartbeat_interval >= config.lease_duration
        {
            return Err(SchedError::Invalid(
                "invalid concurrency or timer configuration",
            ));
        }
        domain::add(Utc::now(), config.lease_duration)?;
        Ok(Self {
            store,
            config,
            handlers: HashMap::new(),
            gates: HashMap::new(),
            strict_handlers: false,
            resilience: Resilience::default(),
            cancellation_grace: Duration::from_millis(100),
            drain_timeout: None,
            write_timeout: Duration::from_secs(30),
            metrics: Metrics::default(),
            worker: Worker::default(),
            batch: false,
            outbox: None,
            wakeup: None,
            dynamic_partitions: None,
        })
    }

    /// Forward all claimed occurrences to a separate durable queue. Run a
    /// normal scheduler on that queue to execute handlers or publish to a broker.
    /// Local handlers and completion batching are unused in dispatcher mode.
    /// # Errors
    /// Returns configuration errors. The destination queue must be declared.
    pub fn dispatcher(
        store: Arc<dyn OutboxStore>,
        config: Config,
        destination: Route,
    ) -> Result<Self> {
        let mut scheduler = Self::new(store.clone(), config)?;
        scheduler.outbox = Some(Outbox { store, destination });
        Ok(scheduler)
    }

    /// # Errors
    /// Rejects zero, sub-microsecond or unrepresentable timeouts.
    pub fn with_resilience(mut self, limits: Resilience) -> Result<Self> {
        for d in [
            limits.execution_timeout,
            limits.store_timeout,
            limits.max_poll_backoff,
        ] {
            domain::add(Utc::now(), d)?;
            if Instant::now().checked_add(d).is_none() {
                return Err(SchedError::Invalid("resilience duration overflow"));
            }
        }
        self.resilience = limits;
        Ok(self)
    }

    /// Bound each final result (including retries) and the entire shutdown drain.
    /// # Errors
    /// Rejects zero or unrepresentable timeouts.
    pub fn with_persistence_limits(mut self, write: Duration, drain: Duration) -> Result<Self> {
        for d in [write, drain] {
            if d.is_zero() || Instant::now().checked_add(d).is_none() {
                return Err(SchedError::Invalid("invalid persistence timeout"));
            }
        }
        self.drain_timeout = Some(drain);
        self.write_timeout = write;
        Ok(self)
    }

    /// Set how long cooperative handlers are given to observe cancellation after
    /// an execution timeout or lease revocation before the task is aborted.
    ///
    /// # Errors
    /// Rejects unrepresentable durations.
    pub fn with_cancellation_grace(mut self, grace: Duration) -> Result<Self> {
        if Instant::now().checked_add(grace).is_none() {
            return Err(SchedError::Invalid("cancellation grace duration overflow"));
        }
        self.cancellation_grace = grace;
        Ok(self)
    }

    #[must_use]
    pub fn with_worker(mut self, worker: Worker) -> Self {
        self.metrics.set_route(&worker.route);
        self.worker = worker;
        self
    }

    /// Require consecutive storage failures before removing readiness.
    /// The default is one. Draining and fatal failures always clear readiness.
    #[must_use]
    pub fn with_readiness_threshold(self, failures: std::num::NonZeroU32) -> Self {
        self.metrics.set_threshold(failures.get());
        self
    }

    /// Group concurrent successful completions in bounded transactions.
    /// During bursts, collect up to 128 entries with a one millisecond window.
    /// Use with SQL stores and lease durations well above the store timeout.
    #[must_use]
    pub fn with_completion_batching(mut self) -> Self {
        self.batch = true;
        self
    }

    /// Wake on notifications and consult [JobStore::idle_delay] after empty
    /// sweeps. [Config::poll_interval] bounds the wait if a notification is lost.
    #[must_use]
    pub fn with_wakeup(mut self, wakeup: Arc<dyn Wakeup>) -> Self {
        self.wakeup = Some(wakeup);
        self
    }

    /// Automatically acquire and rebalance partitions `[0..partition_count)` across
    /// active workers on `self.worker.route.queue()`.
    ///
    /// # Errors
    /// Rejects zero partition counts or zero max partitions.
    pub fn with_dynamic_partitions(
        mut self,
        store: Arc<dyn PartitionStore>,
        partition_count: u16,
        max_partitions: u16,
    ) -> Result<Self> {
        if partition_count == 0 || max_partitions == 0 {
            return Err(SchedError::Invalid(
                "partition_count and max_partitions must be positive",
            ));
        }
        self.metrics.set_dynamic();
        self.dynamic_partitions = Some(DynamicPartitions {
            store,
            partition_count,
            max_partitions,
        });
        Ok(self)
    }

    pub fn health(&self) -> Health {
        self.metrics.health()
    }

    /// Install Unix SIGTERM and SIGINT listeners, then drain on termination.
    /// # Errors
    /// Returns listener, worker or persistence errors.
    #[cfg(unix)]
    pub async fn run_until_sigterm(self) -> Result<()> {
        use tokio::signal::unix::{SignalKind, signal};
        let mut interrupt = signal(SignalKind::interrupt()).map_err(SchedError::store)?;
        let mut term = signal(SignalKind::terminate()).map_err(SchedError::store)?;
        let stop = CancellationToken::new();
        let run = self.run(stop.clone());
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => result,
            _ = term.recv() => {stop.cancel(); run.await}
            _ = interrupt.recv() => {stop.cancel(); run.await}
        }
    }

    pub fn metrics(&self) -> Metrics {
        self.metrics.clone()
    }

    /// Stop on a missing handler. Leave its lease for a compatible replica
    /// instead of spending the job's retry budget.
    #[must_use]
    pub fn with_strict_handlers(mut self) -> Self {
        self.strict_handlers = true;
        self
    }

    /// Limit a handler before claiming work. Built-in stores admit a batch
    /// within the available handler slots. Zero spacing allows bursts.
    /// The breaker pauses new starts after consecutive transient failures.
    /// # Errors
    /// Rejects invalid concurrency, cooldown or time arithmetic.
    pub fn limit_handler(
        &mut self,
        name: impl Into<String>,
        concurrency: usize,
        spacing: Duration,
        breaker: Option<(u32, Duration)>,
    ) -> Result<()> {
        if concurrency == 0
            || concurrency > tokio::sync::Semaphore::MAX_PERMITS
            || Instant::now().checked_add(spacing).is_none()
            || breaker.is_some_and(|(n, d)| {
                n == 0 || d.is_zero() || Instant::now().checked_add(d).is_none()
            })
        {
            return Err(SchedError::Invalid("invalid handler limits"));
        }
        self.gates.insert(
            name.into(),
            Arc::new(HandlerGate {
                concurrency,
                spacing,
                breaker,
                state: std::sync::Mutex::new(GateState {
                    next: Instant::now(),
                    failures: 0,
                    active: 0,
                    starting: false,
                }),
            }),
        );
        Ok(())
    }

    /// Register or replace a handler. Return an error string to apply its retry policy.
    pub fn register<F, Fut>(&mut self, name: impl Into<String>, handler: F)
    where
        F: Fn(Job) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<(), String>> + Send + 'static,
    {
        self.register_with_context(name, move |ctx| {
            let result = handler(ctx.job);
            async move { result.await.map_err(JobError::Transient) }
        });
    }

    /// Register a cooperative handler with typed failures and per-attempt cancellation.
    pub fn register_with_context<F, Fut>(&mut self, name: impl Into<String>, handler: F)
    where
        F: Fn(JobContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = JobResult> + Send + 'static,
    {
        self.handlers
            .insert(name.into(), Arc::new(move |job| Box::pin(handler(job))));
    }

    /// Stop polling on cancellation. Drain all claims, including an in-progress batch.
    /// Poll failures use capped exponential backoff with equal jitter.
    /// Routine lease losses are logged and counted via metrics without failing shutdown.
    ///
    /// # Errors
    /// Returns the first non-lease-loss worker or persistence error after draining the replica.
    pub async fn run(self, stop: CancellationToken) -> Result<()> {
        let draining = stop.child_token();
        let limit = self.drain_timeout.unwrap_or_else(|| {
            // Include an in-flight claim and renewal, then cleanup and persistence.
            self.resilience
                .execution_timeout
                .saturating_add(self.resilience.store_timeout.saturating_mul(2))
                .saturating_add(self.cancellation_grace)
                .saturating_add(self.write_timeout)
        });
        if Instant::now().checked_add(limit).is_none() {
            return Err(SchedError::Invalid("shutdown deadline overflow"));
        }
        let run = self.run_inner(draining.clone());
        tokio::pin!(run);
        tokio::select! {
            biased;
            result = &mut run => result,
            _ = draining.cancelled() => {
                tokio::time::timeout(limit, run).await.map_err(|elapsed| {
                    error!(?limit, "shutdown deadline exceeded, abandoning unconfirmed leases");
                    SchedError::store(elapsed)
                })?
            }
        }
    }

    async fn idle_poll_at(
        &self,
        owned: &[Worker],
        idle: Duration,
        stop: &CancellationToken,
    ) -> Instant {
        let Some(wakeup) = &self.wakeup else {
            return Instant::now() + Jitter::Equal.sample(idle);
        };
        let workers = if owned.is_empty() {
            std::slice::from_ref(&self.worker)
        } else {
            owned
        };
        let fallback = self.config.poll_interval;
        let started = Instant::now();
        let hint = tokio::select! {
            biased;
            _ = stop.cancelled() => return Instant::now(),
            _ = wakeup.notified() => return Instant::now(),
            result = tokio::time::timeout(
                self.resilience.store_timeout.min(fallback),
                self.store.idle_delay(workers, fallback),
            ) => result,
        };
        // A deadline is relative to the store clock. Include the round trip
        // in the sleep budget, and let the claim recheck eligibility.
        if let Ok(Ok(delay)) = hint
            && !delay.is_zero()
        {
            return started + delay.min(fallback);
        }
        // Contention and unavailable hints need short, jittered retries.
        Instant::now() + Jitter::Equal.sample(idle.min(Duration::from_millis(250)))
    }

    async fn run_inner(self, stop: CancellationToken) -> Result<()> {
        if self
            .outbox
            .as_ref()
            .is_some_and(|outbox| outbox.destination.queue() == self.worker.route.queue())
        {
            return Err(SchedError::Invalid(
                "dispatch requires a separate destination queue",
            ));
        }
        if let Some(outbox) = &self.outbox {
            tokio::time::timeout(
                self.resilience.store_timeout,
                outbox.store.validate_destination(&outbox.destination),
            )
            .await
            .map_err(SchedError::store)??;
        }
        let _liveness = Running(self.metrics.health());
        self.metrics.set_route(&self.worker.route);
        self.health().start();
        let mut writer = JoinSet::new();
        let completions = (self.batch && self.outbox.is_none()).then(|| {
            let (tx, rx) = tokio::sync::mpsc::channel((self.config.concurrency as usize).max(256));
            writer.spawn(persist(
                self.store.clone(),
                rx,
                self.resilience.store_timeout,
            ));
            tx
        });
        let mut workers = JoinSet::new();
        let mut failure = None;
        let mut next_poll = Instant::now();
        let mut backoff = self.config.poll_interval;
        let mut backing_off = false;
        let mut idle = Duration::ZERO;
        let cap = self.resilience.max_poll_backoff.max(backoff);
        let mut owned_partitions: Vec<Worker> = Vec::new();
        let mut empty_polls = 0;
        let mut rr_cursor: usize = 0;
        let mut next_rebalance = Instant::now();
        loop {
            let free = self.config.concurrency - workers.len() as u32;
            let now = Instant::now();
            let can_poll =
                free > 0 && (self.dynamic_partitions.is_none() || !owned_partitions.is_empty());
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                Some(result) = writer.join_next(), if !writer.is_empty() => {
                    error!("completion writer stopped unexpectedly");
                    failure = Some(result.err().map(SchedError::store)
                        .unwrap_or(SchedError::Invalid("completion writer stopped")));
                    break;
                }
                Some(result) = workers.join_next(), if !workers.is_empty() => {
                    collect(result, &mut failure);
                    if failure.is_some() { break; }
                    // Persistence can bring a retry or recurring run forward,
                    // or free a queue slot while the poller is asleep.
                    if self.wakeup.is_some() && !backing_off {
                        next_poll = Instant::now();
                        empty_polls = 0;
                    }
                }
                _ = sleep_until(next_rebalance), if self.dynamic_partitions.is_some() => {
                    let dp = self.dynamic_partitions.as_ref().unwrap();
                    let res = tokio::time::timeout(
                        self.resilience.store_timeout,
                        dp.store.acquire_partitions(
                            self.worker.route.queue(),
                            self.worker.name(),
                            dp.partition_count,
                            dp.max_partitions,
                            self.config.lease_duration,
                        ),
                    )
                    .await
                    .map_err(SchedError::store)
                    .and_then(|r| r);
                    match res {
                        Ok(leases) => {
                            empty_polls = 0;
                            owned_partitions.clear();
                            for lease in leases {
                                let route = Route::new(
                                    self.worker.route.queue(),
                                    lease.partition,
                                    self.worker.route.revision(),
                                )?;
                                owned_partitions.push(Worker::new(self.worker.name(), route)?.with_partition_token(lease.token));
                            }
                            self.metrics.set_owned(owned_partitions.len());
                            if owned_partitions.is_empty() {
                                // An idle replica is healthy after a successful rebalance.
                                self.metrics.store_recovered();
                            }
                            next_rebalance = Instant::now() + self.config.heartbeat_interval;
                            if !backing_off && !owned_partitions.is_empty() && next_poll > Instant::now() {
                                next_poll = Instant::now();
                            }
                        }
                        Err(e) if !e.is_retryable() => {
                            error!(code=e.diagnostic_code(),"partition rebalance rejected");
                            failure.get_or_insert(e);
                            break;
                        }
                        Err(err) => {
                            // Stop claiming from stale assignments until a refresh succeeds.
                            owned_partitions.clear();
                            self.metrics.set_owned(0);
                            self.metrics.store_error();
                            warn!(code=err.diagnostic_code(), "partition rebalance failed");
                            next_rebalance =
                                Instant::now() + Jitter::Equal.sample(self.config.heartbeat_interval);
                        }
                    }
                }
                _ = wait_wakeup(self.wakeup.as_deref()), if can_poll && !backing_off && self.wakeup.is_some() && next_poll > now => {
                    idle = Duration::ZERO;
                    next_poll = Instant::now();
                }
                _ = sleep_until(next_poll), if can_poll => {
                    if stop.is_cancelled() { break; }
                    // Each claim commits independently. Start its handlers before
                    // another partition can time out or return an error.
                    let worker = if self.dynamic_partitions.is_some() {
                        let index = rr_cursor % owned_partitions.len();
                        rr_cursor = index + 1;
                        &owned_partitions[index]
                    } else {
                        &self.worker
                    };
                    // Only this poller reserves slots. Existing attempts can free
                    // more slots during a claim, but cannot consume the snapshot.
                    let mut filtered;
                    let (worker, limit) = if self.gates.is_empty() || self.outbox.is_some() {
                        (worker, free.min(512))
                    } else {
                        filtered = worker.clone();
                        let limit = if self.store.supports_handler_batches() { free.min(512) } else { 1 };
                        for (name, gate) in &self.gates {
                            let slots = gate.available_slots();
                            if slots == 0 {
                                filtered.excluded.push(name.clone());
                            } else if slots < limit as usize {
                                filtered.slots.insert(name.clone(), slots);
                            }
                        }
                        (&filtered, limit)
                    };
                    let started = Instant::now();
                    let batch = tokio::time::timeout(
                        self.resilience.store_timeout,
                        self.store.claim_with_context(worker, limit, self.config.lease_duration),
                    )
                    .await
                    .map_err(SchedError::store)
                    .and_then(|result| result);
                    self.metrics.poll(started.elapsed(),batch.is_err());
                    let health = self.health();
                    if stop.is_cancelled() {
                        health.draining();
                    } else if batch.is_ok() {
                        self.metrics.store_recovered();
                    }
                    match batch {
                        Ok(claims) => {
                            backing_off = false;
                            backoff = self.config.poll_interval;
                            // Apply idle backoff only after one full empty sweep.
                            if claims.is_empty() {
                                empty_polls += 1;
                                if empty_polls < owned_partitions.len() {
                                    next_poll = Instant::now();
                                    continue;
                                }
                            }
                            empty_polls = 0;
                            // Drain ready work immediately. Ramp up to the configured
                            // idle interval with independent jitter on each replica.
                            idle = if claims.is_empty() {
                                idle.saturating_mul(2).max(Duration::from_millis(1)).min(backoff)
                            } else {Duration::ZERO};
                            next_poll = if claims.is_empty() {
                                self.idle_poll_at(&owned_partitions, idle, &stop).await
                            } else {
                                Instant::now()
                            };
                            for (claim, trace_context) in claims {
                                let handler = self.handlers.get(&claim.job.handler).cloned();
                                if self.strict_handlers && handler.is_none() && self.outbox.is_none() {
                                    error!(id=%claim.job.id, "missing handler, stopping worker");
                                    failure.get_or_insert(SchedError::Invalid("unregistered handler"));
                                    continue;
                                }
                                let gate = if self.outbox.is_none() {
                                    self.gates.get(&claim.job.handler).map(HandlerGate::reserve)
                                } else { None };
                                let span = info_span!("schedlock.run", id = %claim.job.id,
                                    handler = %claim.job.handler, retries = claim.job.retries,
                                    scheduled_at = %claim.job.scheduled_at);
                                let shutdown = stop.child_token();
                                let cancellation = shutdown.child_token();
                                let delivery = Delivery {
                                    store: self.store.clone(),
                                    completions: completions.clone(),
                                    outbox: self.outbox.clone(),
                                    route: worker.route.clone(),
                                    trace_context,
                                    gate,
                                    shutdown,
                                    cancellation,
                                    grace: self.cancellation_grace,
                                    write_timeout: self.write_timeout,
                                };
                                workers.spawn(execute(
                                    delivery, self.config, self.resilience, self.metrics.clone(),
                                    claim, handler, started,
                                ).instrument(span));
                            }
                            if failure.is_some() { break; }
                        }
                        Err(SchedError::LeaseLost) if self.dynamic_partitions.is_some() => {
                            owned_partitions.clear();
                            self.metrics.set_owned(0);
                            next_rebalance = Instant::now();
                        }
                        Err(e) if !e.is_retryable() => {
                            error!(code=e.diagnostic_code(), "claim rejected");
                            failure.get_or_insert(e);
                            break;
                        }
                        Err(err) => {
                            self.metrics.store_error();
                            backing_off = true;
                            empty_polls = 0;
                            backoff = backoff.saturating_mul(2).min(cap);
                            let delay = Jitter::Equal.sample(backoff);
                            error!(code=err.diagnostic_code(), ?delay, "claim failed, backing off");
                            next_poll = Instant::now() + delay;
                        }
                    }

                }
            }
        }
        self.metrics.set_owned(0);
        self.health().draining();
        stop.cancel();
        if let Some(dp) = &self.dynamic_partitions {
            let release = tokio::time::timeout(
                self.resilience.store_timeout,
                dp.store
                    .release_partitions(self.worker.route.queue(), self.worker.name()),
            )
            .await
            .map_err(SchedError::store)
            .and_then(|r| r);
            if let Err(err) = release {
                warn!(
                    code = err.diagnostic_code(),
                    "partition release failed, waiting for expiry"
                );
            }
        }
        drop(completions);
        while let Some(result) = workers.join_next().await {
            collect(result, &mut failure);
        }
        if let Some(result) = writer.join_next().await {
            result.map_err(SchedError::store)?;
        }
        failure.map_or(Ok(()), Err)
    }
}

async fn wait_wakeup(wakeup: Option<&dyn Wakeup>) {
    if let Some(w) = wakeup {
        w.notified().await;
    } else {
        std::future::pending::<()>().await;
    }
}

fn collect(
    result: std::result::Result<Result<()>, tokio::task::JoinError>,
    failure: &mut Option<SchedError>,
) {
    match result.map_err(SchedError::store).and_then(|r| r) {
        Ok(()) => {}
        Err(SchedError::LeaseLost) => {
            warn!("worker lost lease ownership");
        }
        Err(err) => {
            error!(
                code = err.diagnostic_code(),
                "worker failed to persist its result"
            );
            failure.get_or_insert(err);
        }
    }
}

struct Running(Health);
impl Drop for Running {
    fn drop(&mut self) {
        self.0.stopped();
    }
}

#[derive(Clone)]
struct Outbox {
    store: Arc<dyn OutboxStore>,
    destination: Route,
}

struct HandlerGate {
    concurrency: usize,
    spacing: Duration,
    breaker: Option<(u32, Duration)>,
    state: std::sync::Mutex<GateState>,
}

struct GateState {
    next: Instant,
    failures: u32,
    active: usize,
    starting: bool,
}

impl HandlerGate {
    fn available_slots(&self) -> usize {
        let state = self.state.lock().unwrap();
        if state.starting || state.next > Instant::now() {
            return 0;
        }
        let free = self.concurrency - state.active;
        if self.spacing.is_zero() {
            free
        } else {
            free.min(1)
        }
    }

    // A failure from another job may open the breaker while this claim is
    // in flight. Honor the admission already given, then block new claims.
    fn reserve(self: &Arc<Self>) -> GateAttempt {
        let mut state = self.state.lock().unwrap();
        state.active += 1;
        state.starting = !self.spacing.is_zero();
        GateAttempt {
            gate: self.clone(),
            started: false,
            failed: true,
        }
    }
}

struct GateAttempt {
    gate: Arc<HandlerGate>,
    started: bool,
    failed: bool,
}

impl GateAttempt {
    async fn run(mut self, handler: Handler, ctx: JobContext) -> JobResult {
        {
            let mut state = self.gate.state.lock().unwrap();
            state.starting = false;
            state.next = state.next.max(Instant::now() + self.gate.spacing);
            self.started = true;
        }
        let result = handler(ctx).await;
        self.failed = matches!(result, Err(JobError::Transient(_)));
        result
    }
}

impl Drop for GateAttempt {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().unwrap();
        state.active -= 1;
        if !self.started {
            state.starting = false;
            return;
        }
        let Some((limit, cooldown)) = self.gate.breaker else {
            return;
        };
        if self.failed {
            state.failures += 1;
            if state.failures >= limit {
                state.next = state.next.max(Instant::now() + cooldown);
                state.failures = 0;
            }
        } else {
            state.failures = 0;
        }
    }
}

struct Delivery {
    gate: Option<GateAttempt>,
    store: Arc<dyn JobStore>,
    completions: Option<CompletionSender>,
    outbox: Option<Outbox>,
    route: Route,
    trace_context: Option<TraceCarrier>,
    shutdown: CancellationToken,
    cancellation: CancellationToken,
    grace: Duration,
    write_timeout: Duration,
}

async fn execute(
    Delivery {
        store,
        completions,
        outbox,
        route,
        trace_context,
        gate,
        shutdown,
        cancellation,
        grace,
        write_timeout,
    }: Delivery,
    config: Config,
    limits: Resilience,
    metrics: Metrics,
    claim: Claim,
    handler: Option<Handler>,
    started: Instant,
) -> Result<()> {
    let _cancel = cancellation.clone().drop_guard();
    let lease_lost = CancellationToken::new();
    let start_lag = Utc::now()
        .signed_duration_since(claim.job.scheduled_at)
        .to_std()
        .unwrap_or_default();
    let _active = metrics.start(claim.job.retries, start_lag);
    let began = Instant::now();
    #[cfg(feature = "opentelemetry")]
    let job_id = claim.job.id;
    #[cfg(feature = "opentelemetry")]
    let handler_name = claim.job.handler.clone();
    #[cfg(feature = "opentelemetry")]
    let job_retries = claim.job.retries;
    #[cfg(feature = "opentelemetry")]
    let scheduled_at = claim.job.scheduled_at;
    let mut failure_kind = None;
    let mut timed_out = false;
    let work = async {
        let mut deadline = started + config.lease_duration;
        if Instant::now() >= deadline {
            return Err(SchedError::LeaseLost);
        }
        let lease = claim.lease;
        // A task boundary catches panics. The timer runs independently of database renewals.
        let mut task = JoinSet::new();
        let ctx = JobContext {
            job: claim.job,
            cancellation: cancellation.clone(),
            shutdown,
            lease_lost: lease_lost.clone(),
        };
        let dispatch = outbox.is_some();
        let has_handler = handler.is_some();
        let run = async move {
            if dispatch {
                return Ok(());
            }
            match handler {
                Some(handler) => match gate {
                    Some(gate) => gate.run(handler, ctx).await,
                    None => handler(ctx).await,
                },
                None => Err(JobError::Transient("unregistered handler".to_owned())),
            }
        };
        #[cfg(feature = "opentelemetry")]
        let run = run.with_current_context();
        task.spawn(run.in_current_span());
        let exec_deadline = began + limits.execution_timeout;
        let mut heartbeat = started + config.heartbeat_interval;
        let outcome = loop {
            tokio::select! {
                biased;
                _ = sleep_until(deadline) => {
                    return revoke(&lease_lost, &cancellation, &mut task, grace).await;
                }
                Some(outcome) = task.join_next() => break match outcome {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(err)) => {
                        failure_kind = Some(if !dispatch && !has_handler {
                            metrics::OutcomeKind::MissingHandler
                        } else {
                            match &err {
                                JobError::Transient(_) => metrics::OutcomeKind::Transient,
                                JobError::Permanent(_) => metrics::OutcomeKind::Permanent,
                            }
                        });
                        Err(err)
                    }
                    Err(_) => {
                        failure_kind = Some(metrics::OutcomeKind::Panic);
                        Err(JobError::Transient("handler panicked or was aborted".to_owned()))
                    }
                },
                _ = sleep_until(exec_deadline) => {
                    timed_out = true;
                    failure_kind = Some(metrics::OutcomeKind::Timeout);
                    cancellation.cancel();
                    let wait = grace.min(deadline.saturating_duration_since(Instant::now()));
                    let _ = tokio::time::timeout(wait, task.join_next()).await;
                    task.abort_all();
                    break Err(JobError::Transient("execution timeout".to_owned()));
                }
                _ = sleep_until(heartbeat) => {
                    let sent = Instant::now();
                    let until = deadline.min(sent + limits.store_timeout);
                    let renewal = tokio::time::timeout_at(until,
                        store.extend_lease(lease, config.lease_duration)).await;
                    match renewal {
                        Ok(Ok(())) => {
                            metrics.store_recovered();
                            deadline = sent + config.lease_duration;
                            heartbeat = sent + config.heartbeat_interval;
                        }
                        Ok(Err(SchedError::LeaseLost)) => {
                            return revoke(&lease_lost, &cancellation, &mut task, grace).await;
                        }
                        failed => {
                            let err = failed.map_err(SchedError::store).and_then(|r| r).unwrap_err();
                            metrics.renew_error();
                            warn!(code=err.diagnostic_code(), "heartbeat failed");
                            if !err.is_retryable() {
                                let _ = revoke(&lease_lost, &cancellation, &mut task, grace).await;
                                return Err(err);
                            }
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            let retry = config.heartbeat_interval.min(remaining / 2).max(Duration::from_millis(10));
                            heartbeat = Instant::now() + Jitter::Equal.sample(retry);
                        }
                    }
                }
            }
        };
        cancellation.cancel();
        if Instant::now() >= deadline {
            return Err(SchedError::LeaseLost);
        }
        // Keep the same fenced write alive across heartbeats, even during queue
        // backpressure. An uncertain commit must never cause a local handler rerun.
        let persist = async {
            let mut delay = Duration::from_millis(25);
            for attempt in 1..=8 {
                let write = async {
                    match &outcome {
                        Ok(()) => match &outbox {
                            Some(o) => o.store.dispatch(lease, &o.destination).await.map(|_| ()),
                            None => store.complete_trigger(lease).await,
                        },
                        Err(JobError::Transient(msg)) => {
                            store.fail_trigger(lease, msg.clone()).await
                        }
                        Err(JobError::Permanent(msg)) => {
                            store.update(lease, Update::Permanent(msg.clone())).await
                        }
                    }
                };
                let result = if let Some(sender) = &completions
                    && outcome.is_ok()
                {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    sender
                        .send((lease, tx))
                        .await
                        .map_err(|_| SchedError::Invalid("completion writer closed"))?;
                    rx.await
                        .map_err(|_| SchedError::Invalid("completion writer stopped"))?
                } else {
                    tokio::time::timeout(limits.store_timeout, write)
                        .await
                        .map_err(SchedError::store)
                        .and_then(|r| r)
                };
                match result {
                    Ok(()) => {
                        metrics.store_recovered();
                        return Ok(());
                    }
                    Err(SchedError::LeaseLost) => return Err(SchedError::LeaseLost),
                    Err(err) => {
                        metrics.write_error();
                        warn!(code = err.diagnostic_code(), attempt, "final write failed");
                        if !err.is_retryable() || attempt == 8 {
                            return Err(err);
                        }
                        tokio::time::sleep(Jitter::Equal.sample(delay)).await;
                        delay = (delay * 2).min(Duration::from_secs(1));
                    }
                }
            }
            unreachable!()
        };
        let persist = async {
            tokio::time::timeout(write_timeout, persist)
                .await
                .map_err(|elapsed| {
                    metrics.write_error();
                    error!(?write_timeout, "final write deadline exceeded");
                    SchedError::store(elapsed)
                })?
        };
        tokio::pin!(persist);
        loop {
            tokio::select! {
                biased;
                _ = sleep_until(deadline) => return Err(SchedError::LeaseLost),
                result = &mut persist => return result,
                _ = sleep_until(heartbeat) => {}
            }
            let sent = Instant::now();
            let renew = tokio::time::timeout_at(
                deadline.min(sent + limits.store_timeout),
                store.extend_lease(lease, config.lease_duration),
            );
            let renewal = tokio::select! {
                biased;
                result = &mut persist => return result,
                result = renew => result.map_err(SchedError::store).and_then(|r| r),
            };
            match renewal {
                Ok(()) => {
                    metrics.store_recovered();
                    deadline = sent + config.lease_duration;
                    heartbeat = sent + config.heartbeat_interval;
                }
                Err(SchedError::LeaseLost) => return Err(SchedError::LeaseLost),
                Err(err) => {
                    metrics.renew_error();
                    warn!(
                        code = err.diagnostic_code(),
                        "heartbeat failed during final write"
                    );
                    if !err.is_retryable() {
                        return Err(err);
                    }
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    let retry = config
                        .heartbeat_interval
                        .min(remaining / 2)
                        .max(Duration::from_millis(10));
                    heartbeat = Instant::now() + Jitter::Equal.sample(retry);
                }
            }
        }
    };
    #[cfg(feature = "opentelemetry")]
    let context = {
        let parent = trace_context
            .as_ref()
            .map_or_else(Context::current, TraceCarrier::parent);
        let span = global::tracer("schedlock").start_with_context("schedlock.execute", &parent);
        parent.with_span(span)
    };
    #[cfg(feature = "opentelemetry")]
    let work = work.with_context(context.clone());
    let result = work.await;
    let outcome_kind = match &result {
        Ok(()) => failure_kind.unwrap_or(metrics::OutcomeKind::Succeeded),
        Err(SchedError::LeaseLost) => {
            metrics.lost();
            if timed_out {
                metrics::OutcomeKind::Timeout
            } else {
                metrics::OutcomeKind::LeaseLost
            }
        }
        Err(_) => {
            if timed_out {
                metrics::OutcomeKind::Timeout
            } else {
                metrics::OutcomeKind::StoreError
            }
        }
    };
    metrics.finish(began.elapsed(), outcome_kind);
    #[cfg(feature = "opentelemetry")]
    {
        let span = context.span();
        span.set_attribute(KeyValue::new("schedlock.job.id", job_id.to_string()));
        span.set_attribute(KeyValue::new("schedlock.handler", handler_name));
        span.set_attribute(KeyValue::new("schedlock.queue", route.queue().to_owned()));
        span.set_attribute(KeyValue::new(
            "schedlock.partition",
            i64::from(route.partition()),
        ));
        span.set_attribute(KeyValue::new("schedlock.retries", i64::from(job_retries)));
        span.set_attribute(KeyValue::new(
            "schedlock.scheduled_at",
            scheduled_at.to_rfc3339(),
        ));
        span.set_attribute(KeyValue::new(
            "schedlock.start_lag_ms",
            start_lag.as_secs_f64() * 1000.0,
        ));
        span.set_attribute(KeyValue::new("schedlock.timeout", timed_out));
        span.set_attribute(KeyValue::new("schedlock.outcome", outcome_kind.as_str()));
        span.set_status(if outcome_kind == metrics::OutcomeKind::Succeeded {
            Status::Ok
        } else {
            Status::error("execution failed")
        });
        span.end();
    }
    #[cfg(not(feature = "opentelemetry"))]
    let _ = (route, trace_context);
    result
}

async fn revoke<T: 'static>(
    lease_lost: &CancellationToken,
    cancel: &CancellationToken,
    handler: &mut JoinSet<T>,
    grace: Duration,
) -> Result<()> {
    lease_lost.cancel();
    cancel.cancel();
    // Give cooperative handlers a bounded chance to observe revocation. Ignore
    // their result, then abort any remaining task. No stale write is attempted.
    let _ = tokio::time::timeout(grace, handler.join_next()).await;
    handler.abort_all();
    Err(SchedError::LeaseLost)
}
