use crate::*;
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
struct DynamicPartitions {
    store: Arc<dyn PartitionStore>,
    partition_count: u16,
    max_partitions: u16,
}

pub struct Scheduler {
    store: Arc<dyn JobStore>,
    config: Config,
    handlers: HashMap<String, Handler>,
    resilience: Resilience,
    cancellation_grace: Duration,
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
            resilience: Resilience::default(),
            cancellation_grace: Duration::from_millis(10),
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

    /// Group concurrent successful completions in bounded transactions.
    /// Use with SQL stores and lease durations well above the store timeout.
    #[must_use]
    pub fn with_completion_batching(mut self) -> Self {
        self.batch = true;
        self
    }

    /// Wake the idle polling loop immediately when notified.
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

    /// Install a Unix SIGTERM listener, then drain on termination.
    /// # Errors
    /// Returns listener, worker or persistence errors.
    #[cfg(unix)]
    pub async fn run_until_sigterm(self) -> Result<()> {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).map_err(SchedError::store)?;
        let stop = CancellationToken::new();
        let run = self.run(stop.clone());
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => result,
            _ = term.recv() => {stop.cancel(); run.await}
        }
    }

    pub fn metrics(&self) -> Metrics {
        self.metrics.clone()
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
        if self
            .outbox
            .as_ref()
            .is_some_and(|outbox| outbox.destination.queue() == self.worker.route.queue())
        {
            return Err(SchedError::Invalid(
                "dispatch requires a separate destination queue",
            ));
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
        let mut idle = Duration::ZERO;
        let cap = self.resilience.max_poll_backoff.max(backoff);
        let mut owned_partitions: Vec<u16> = Vec::new();
        let mut rr_cursor: usize = 0;
        let mut next_rebalance = Instant::now();
        loop {
            let free = self.config.concurrency - workers.len() as u32;
            let now = Instant::now();
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                Some(result) = workers.join_next(), if !workers.is_empty() => {
                    collect(result, &mut failure);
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
                            owned_partitions = leases.into_iter().map(|l| l.partition).collect();
                            next_rebalance = Instant::now() + self.config.heartbeat_interval;
                            if !owned_partitions.is_empty() && next_poll > Instant::now() {
                                next_poll = Instant::now();
                            }
                        }
                        Err(e @ SchedError::Invalid(_)) => {
                            failure.get_or_insert(e);
                            break;
                        }
                        Err(err) => {
                            warn!(%err, "partition rebalance failed");
                            next_rebalance =
                                Instant::now() + Jitter::Equal.sample(self.config.heartbeat_interval);
                        }
                    }
                }
                _ = wait_wakeup(self.wakeup.as_deref()), if free > 0 && self.wakeup.is_some() && next_poll > now => {
                    idle = Duration::ZERO;
                    next_poll = Instant::now();
                }
                _ = sleep_until(next_poll), if free > 0 => {
                    if stop.is_cancelled() { break; }
                    let started = Instant::now();
                    let batch = if self.dynamic_partitions.is_some() {
                        if owned_partitions.is_empty() {
                            Ok(Vec::new())
                        } else {
                            let mut remaining = free;
                            let mut all_claims = Vec::new();
                            let mut claim_err = None;
                            let count = owned_partitions.len();
                            for offset in 0..count {
                                if remaining == 0 {
                                    break;
                                }
                                let part = owned_partitions[(rr_cursor + offset) % count];
                                let worker = Worker::new(
                                    self.worker.name(),
                                    Route::new(
                                        self.worker.route.queue(),
                                        part,
                                        self.worker.route.revision(),
                                    )?,
                                )?;
                                match tokio::time::timeout(
                                    self.resilience.store_timeout,
                                    self.store.claim_for(
                                        &worker,
                                        remaining.min(512),
                                        self.config.lease_duration,
                                    ),
                                )
                                .await
                                .map_err(SchedError::store)
                                .and_then(|result| result)
                                {
                                    Ok(claims) => {
                                        remaining = remaining.saturating_sub(claims.len() as u32);
                                        all_claims.extend(claims);
                                    }
                                    Err(err) => {
                                        claim_err = Some(err);
                                        break;
                                    }
                                }
                            }
                            rr_cursor = (rr_cursor + 1) % count;
                            match claim_err {
                                Some(err) => Err(err),
                                None => Ok(all_claims),
                            }
                        }
                    } else {
                        tokio::time::timeout(
                            self.resilience.store_timeout,
                            self.store.claim_for(&self.worker, free.min(512), self.config.lease_duration),
                        )
                        .await
                        .map_err(SchedError::store)
                        .and_then(|result| result)
                    };
                    self.metrics.poll(started.elapsed(),batch.is_err());
                    let health = self.health();
                    if stop.is_cancelled() {
                        health.draining();
                    } else if batch.is_ok() {
                        health.available();
                    } else {
                        health.unavailable();
                    }
                    match batch {
                        Ok(claims) => {
                            backoff = self.config.poll_interval;
                            // Drain ready work immediately. Ramp up to the configured
                            // idle interval with independent jitter on each replica.
                            idle = if claims.is_empty() {
                                idle.saturating_mul(2).max(Duration::from_millis(1)).min(backoff)
                            } else {Duration::ZERO};
                            next_poll = Instant::now() + Jitter::Equal.sample(idle);
                            for claim in claims {
                                let handler = self.handlers.get(&claim.job.handler).cloned();
                                let span = info_span!("schedlock.run", id = %claim.job.id,
                                    handler = %claim.job.handler, retries = claim.job.retries,
                                    scheduled_at = %claim.job.scheduled_at);
                                let shutdown = stop.child_token();
                                let cancellation = shutdown.child_token();
                                let delivery = Delivery {
                                    store: self.store.clone(),
                                    completions: completions.clone(),
                                    outbox: self.outbox.clone(),
                                    route: self.worker.route.clone(),
                                    shutdown,
                                    cancellation,
                                    grace: self.cancellation_grace,
                                };
                                workers.spawn(execute(
                                    delivery, self.config, self.resilience, self.metrics.clone(),
                                    claim, handler, started,
                                ).instrument(span));
                            }
                        }
                        Err(e @ SchedError::Invalid(_)) => {
                            failure.get_or_insert(e);
                            break;
                        }
                        Err(_) => {
                            self.metrics.store_error();
                            backoff = backoff.saturating_mul(2).min(cap);
                            let delay = Jitter::Equal.sample(backoff);
                            error!(?delay, "claim failed, backing off");
                            next_poll = Instant::now() + delay;
                        }
                    }

                }
            }
        }
        self.health().draining();
        if let Some(dp) = &self.dynamic_partitions {
            let _ = tokio::time::timeout(
                self.resilience.store_timeout,
                dp.store
                    .release_partitions(self.worker.route.queue(), self.worker.name()),
            )
            .await;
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
            error!(%err, "worker failed to persist its result");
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

type Completion = (Lease, tokio::sync::oneshot::Sender<Result<()>>);
type Sender = tokio::sync::mpsc::Sender<Completion>;

async fn persist(
    store: Arc<dyn JobStore>,
    mut rx: tokio::sync::mpsc::Receiver<Completion>,
    timeout: Duration,
) {
    let mut batch = Vec::new();
    while rx.recv_many(&mut batch, 128).await > 0 {
        batch.retain(|(_, tx)| !tx.is_closed());
        if batch.is_empty() {
            continue;
        }
        let leases: Vec<_> = batch.iter().map(|(lease, _)| *lease).collect();
        let result = tokio::time::timeout(timeout, store.complete_batch(&leases)).await;
        match result {
            Ok(Ok(results)) if results.len() == batch.len() => {
                for ((_, tx), result) in batch.drain(..).zip(results) {
                    let _ = tx.send(result);
                }
            }
            Ok(Ok(results)) => {
                error!(
                    expected = batch.len(),
                    actual = results.len(),
                    "complete_batch returned mismatched result count"
                );
                batch.clear();
            }
            Ok(Err(err)) => {
                error!(%err, batch = batch.len(), "complete_batch failed");
                batch.clear();
            }
            Err(_) => {
                error!(batch = batch.len(), "complete_batch timed out");
                batch.clear();
            }
        }
    }
}

#[derive(Clone)]
struct Outbox {
    store: Arc<dyn OutboxStore>,
    destination: Route,
}

struct Delivery {
    store: Arc<dyn JobStore>,
    completions: Option<Sender>,
    outbox: Option<Outbox>,
    route: Route,
    shutdown: CancellationToken,
    cancellation: CancellationToken,
    grace: Duration,
}

async fn execute(
    Delivery {
        store,
        completions,
        outbox,
        route,
        shutdown,
        cancellation,
        grace,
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
                Some(handler) => handler(ctx).await,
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
                        _ => {
                            metrics.renew_error();
                            warn!("heartbeat failed");
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            let retry = config.heartbeat_interval.min(remaining / 2).max(Duration::from_millis(10));
                            heartbeat = Instant::now() + Jitter::Equal.sample(retry);
                        }
                    }
                }
            }
        };
        cancellation.cancel();
        let mut delay = Duration::from_millis(25);
        // Retry the same fenced write, never the handler. An ambiguous commit may
        // produce LeaseLost, which must not be reported as a confirmed success.
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(SchedError::LeaseLost);
            }
            let result = match &outcome {
                Ok(()) => {
                    if let Some(outbox) = &outbox {
                        let write = outbox.store.dispatch(lease, &outbox.destination);
                        tokio::time::timeout_at(deadline.min(now + limits.store_timeout), write)
                            .await
                            .map_err(SchedError::store)
                            .and_then(|r| r)
                            .map(|_| ())
                    } else if let Some(sender) = &completions {
                        let (tx, rx) = tokio::sync::oneshot::channel();
                        match tokio::time::timeout_at(
                            deadline.min(now + limits.store_timeout),
                            sender.send((lease, tx)),
                        )
                        .await
                        {
                            Ok(Ok(())) => match tokio::time::timeout_at(deadline, rx).await {
                                Ok(received) => received.map_err(SchedError::store).and_then(|r| r),
                                Err(_) => return Err(SchedError::LeaseLost),
                            },
                            Ok(Err(err)) => Err(SchedError::store(err)),
                            Err(err) => Err(SchedError::store(err)),
                        }
                    } else {
                        let write = store.complete_trigger(lease);
                        tokio::time::timeout_at(deadline.min(now + limits.store_timeout), write)
                            .await
                            .map_err(SchedError::store)
                            .and_then(|r| r)
                    }
                }
                Err(JobError::Transient(message)) => {
                    let write = store.fail_trigger(lease, message.clone());
                    tokio::time::timeout_at(deadline.min(now + limits.store_timeout), write)
                        .await
                        .map_err(SchedError::store)
                        .and_then(|r| r)
                }
                Err(JobError::Permanent(message)) => {
                    let write = store.update(lease, Update::Permanent(message.clone()));
                    tokio::time::timeout_at(deadline.min(now + limits.store_timeout), write)
                        .await
                        .map_err(SchedError::store)
                        .and_then(|r| r)
                }
            };
            match result {
                Err(SchedError::Store(_)) => {
                    metrics.write_error();
                    let retry_at = Instant::now() + Jitter::Equal.sample(delay);
                    delay = (delay * 2).min(Duration::from_secs(1));
                    sleep_until(deadline.min(heartbeat).min(retry_at)).await;
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(SchedError::LeaseLost);
                    }
                    if now >= heartbeat {
                        let sent = now;
                        let until = deadline.min(sent + limits.store_timeout);
                        let renewal = tokio::time::timeout_at(
                            until,
                            store.extend_lease(lease, config.lease_duration),
                        )
                        .await;
                        match renewal {
                            Ok(Ok(())) => {
                                metrics.store_recovered();
                                deadline = sent + config.lease_duration;
                                heartbeat = sent + config.heartbeat_interval;
                            }
                            Ok(Err(SchedError::LeaseLost)) => return Err(SchedError::LeaseLost),
                            _ => {
                                metrics.renew_error();
                                warn!("heartbeat failed during final write retry");
                                let remaining = deadline.saturating_duration_since(Instant::now());
                                let retry = config
                                    .heartbeat_interval
                                    .min(remaining / 2)
                                    .max(Duration::from_millis(10));
                                heartbeat = Instant::now() + Jitter::Equal.sample(retry);
                                if Instant::now() < retry_at {
                                    sleep_until(deadline.min(retry_at)).await;
                                }
                            }
                        }
                    }
                }
                other => {
                    if other.is_ok() {
                        metrics.store_recovered();
                    }
                    return other;
                }
            }
        }
    };
    #[cfg(feature = "opentelemetry")]
    let context =
        Context::current_with_span(global::tracer("schedlock").start("schedlock.execute"));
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
    let _ = route;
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
