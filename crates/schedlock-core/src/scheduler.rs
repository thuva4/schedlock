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

/// The child token is cancelled on shutdown or when this attempt ends.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct JobContext {
    pub job: Job,
    pub cancellation: CancellationToken,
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
pub struct Scheduler {
    store: Arc<dyn JobStore>,
    config: Config,
    handlers: HashMap<String, Handler>,
    resilience: Resilience,
    metrics: Metrics,
    worker: Worker,
    batch: bool,
    outbox: Option<Outbox>,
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
            metrics: Metrics::default(),
            worker: Worker::default(),
            batch: false,
            outbox: None,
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
        }
        self.resilience = limits;
        Ok(self)
    }

    #[must_use]
    pub fn with_worker(mut self, worker: Worker) -> Self {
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
    ///
    /// # Errors
    /// Returns the first worker or persistence error after draining the replica.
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
        self.health().set_ready(false);
        let mut writer = JoinSet::new();
        let completions = (self.batch && self.outbox.is_none()).then(|| {
            let (tx, rx) = tokio::sync::mpsc::channel(256);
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
        loop {
            let free = self.config.concurrency - workers.len() as u32;
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                Some(result) = workers.join_next(), if !workers.is_empty() => {
                    collect(result, &mut failure);
                }
                _ = sleep_until(next_poll), if free > 0 => {
                    if stop.is_cancelled() { break; }
                    let started = Instant::now();
                    let batch = tokio::time::timeout(self.resilience.store_timeout,
                        self.store.claim_for(&self.worker, free.min(512), self.config.lease_duration))
                        .await.map_err(SchedError::store).and_then(|result| result);
                    self.metrics.poll(started.elapsed(),batch.is_err());
                    self.health().set_ready(batch.is_ok() && !stop.is_cancelled());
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
                                let delivery = Delivery {
                                    store: self.store.clone(),
                                    completions: completions.clone(),
                                    outbox: self.outbox.clone(),
                                    cancellation: stop.child_token(),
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
        self.health().set_ready(false);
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

fn collect(
    result: std::result::Result<Result<()>, tokio::task::JoinError>,
    failure: &mut Option<SchedError>,
) {
    if let Err(err) = result.map_err(SchedError::store).and_then(|r| r) {
        error!(%err, "worker lost ownership or failed to persist its result");
        failure.get_or_insert(err);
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
        let leases: Vec<_> = batch.iter().map(|(lease, _)| *lease).collect();
        let result = tokio::time::timeout(timeout, store.complete_batch(&leases)).await;
        match result {
            Ok(Ok(results)) if results.len() == batch.len() => {
                for ((_, tx), result) in batch.drain(..).zip(results) {
                    let _ = tx.send(result);
                }
            }
            _ => {
                // A dropped response becomes a retryable store error. Every
                // retry carries the original token and rechecks expiry.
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
    cancellation: CancellationToken,
}

async fn execute(
    Delivery {
        store,
        completions,
        outbox,
        cancellation,
    }: Delivery,
    config: Config,
    limits: Resilience,
    metrics: Metrics,
    claim: Claim,
    handler: Option<Handler>,
    started: Instant,
) -> Result<()> {
    let _cancel = cancellation.clone().drop_guard();
    let _active = metrics.start();
    let began = Instant::now();
    let mut timed_out = false;
    let mut success = false;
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
        };
        let dispatch = outbox.is_some();
        let run = async move {
            tokio::time::timeout(limits.execution_timeout, async move {
                if dispatch {
                    return Ok(());
                }
                match handler {
                    Some(handler) => handler(ctx).await,
                    None => Err(JobError::Transient("unregistered handler".to_owned())),
                }
            })
            .await
        };
        #[cfg(feature = "opentelemetry")]
        let run = run.with_current_context();
        task.spawn(run.in_current_span());
        let mut heartbeat = started + config.heartbeat_interval;
        let outcome = loop {
            tokio::select! {
                biased;
                _ = sleep_until(deadline) => return revoke(&cancellation,&mut task).await,
                Some(outcome) = task.join_next() => break match outcome {
                    Ok(Ok(result)) => result,
                    Ok(Err(_)) => {
                        timed_out = true;
                        Err(JobError::Transient("execution timeout".to_owned()))
                    }
                    Err(_) => Err(JobError::Transient("handler panicked or was aborted".to_owned())),
                },
                _ = sleep_until(heartbeat) => {
                    let sent = Instant::now();
                    let until = deadline.min(sent + limits.store_timeout);
                    let renewal = tokio::time::timeout_at(until,
                        store.extend_lease(lease, config.lease_duration)).await;
                    match renewal {
                        Ok(Ok(())) => {
                            deadline = sent + config.lease_duration;
                            heartbeat = sent + config.heartbeat_interval;
                        }
                        Ok(Err(SchedError::LeaseLost)) => return revoke(&cancellation,&mut task).await,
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
            let write = async {
                match &outcome {
                    Ok(()) => {
                        if let Some(outbox) = &outbox {
                            outbox
                                .store
                                .dispatch(lease, &outbox.destination)
                                .await
                                .map(|_| ())
                        } else if let Some(sender) = &completions {
                            let (tx, rx) = tokio::sync::oneshot::channel();
                            sender.send((lease, tx)).await.map_err(SchedError::store)?;
                            rx.await.map_err(SchedError::store)?
                        } else {
                            store.complete_trigger(lease).await
                        }
                    }
                    Err(JobError::Transient(message)) => {
                        store.fail_trigger(lease, message.clone()).await
                    }
                    Err(JobError::Permanent(message)) => {
                        store
                            .update(lease, Update::Permanent(message.clone()))
                            .await
                    }
                }
            };
            let result = tokio::time::timeout_at(deadline.min(now + limits.store_timeout), write)
                .await
                .map_err(SchedError::store)
                .and_then(|r| r);
            match result {
                Err(SchedError::Store(_)) => {
                    metrics.write_error();
                    sleep_until(deadline.min(Instant::now() + Jitter::Equal.sample(delay))).await;
                    delay = (delay * 2).min(Duration::from_secs(1));
                }
                other => {
                    success = other.is_ok() && outcome.is_ok();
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
    if matches!(result, Err(SchedError::LeaseLost)) {
        metrics.lost();
    }
    metrics.finish(began.elapsed(), success, timed_out);
    #[cfg(feature = "opentelemetry")]
    {
        let span = context.span();
        span.set_attribute(KeyValue::new("schedlock.timeout", timed_out));
        span.set_status(if success {
            Status::Ok
        } else {
            Status::error("execution failed")
        });
        span.end();
    }
    result
}

async fn revoke<T: 'static>(cancel: &CancellationToken, handler: &mut JoinSet<T>) -> Result<()> {
    cancel.cancel();
    // Give cooperative handlers a bounded chance to observe revocation. Ignore
    // their result, then abort any remaining task. No stale write is attempted.
    let _ = tokio::time::timeout(Duration::from_millis(10), handler.join_next()).await;
    handler.abort_all();
    Err(SchedError::LeaseLost)
}
