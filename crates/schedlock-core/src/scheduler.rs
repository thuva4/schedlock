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

type HandlerResult = std::result::Result<(), String>;
type Handler =
    Arc<dyn Fn(Job) -> Pin<Box<dyn Future<Output = HandlerResult> + Send>> + Send + Sync>;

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
    health: Health,
    batch: bool,
}

impl Scheduler {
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
            health: Health::default(),
            batch: false,
        })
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
        self.health.clone()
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
        Fut: Future<Output = HandlerResult> + Send + 'static,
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
        let _liveness = Running(self.health.clone());
        self.health.set_ready(false);
        let mut writer = JoinSet::new();
        let completions = self.batch.then(|| {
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
                    self.health.set_ready(batch.is_ok() && !stop.is_cancelled());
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
                                workers.spawn(execute((self.store.clone(),completions.clone()), self.config, self.resilience, self.metrics.clone(), claim, handler, started)
                                    .instrument(span));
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
        self.health.set_ready(false);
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

async fn execute(
    (store, completions): (Arc<dyn JobStore>, Option<Sender>),
    config: Config,
    limits: Resilience,
    metrics: Metrics,
    claim: Claim,
    handler: Option<Handler>,
    started: Instant,
) -> Result<()> {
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
        let run = async move {
            tokio::time::timeout(limits.execution_timeout, async move {
                match handler {
                    Some(handler) => handler(claim.job).await,
                    None => Err("unregistered handler".to_owned()),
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
                _ = sleep_until(deadline) => return Err(SchedError::LeaseLost),
                Some(outcome) = task.join_next() => break match outcome {
                    Ok(Ok(result)) => result,
                    Ok(Err(_)) => {
                        timed_out = true;
                        Err("execution timeout".to_owned())
                    }
                    Err(_) => Err("handler panicked or was aborted".to_owned()),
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
                        Ok(Err(SchedError::LeaseLost)) => return Err(SchedError::LeaseLost),
                        _ => {
                            metrics.store_error();
                            warn!("heartbeat failed");
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            let retry = config.heartbeat_interval.min(remaining / 2).max(Duration::from_millis(10));
                            heartbeat = Instant::now() + Jitter::Equal.sample(retry);
                        }
                    }
                }
            }
        };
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
                        if let Some(sender) = &completions {
                            let (tx, rx) = tokio::sync::oneshot::channel();
                            sender.send((lease, tx)).await.map_err(SchedError::store)?;
                            rx.await.map_err(SchedError::store)?
                        } else {
                            store.complete_trigger(lease).await
                        }
                    }
                    Err(message) => store.fail_trigger(lease, message.clone()).await,
                }
            };
            let result = tokio::time::timeout_at(deadline.min(now + limits.store_timeout), write)
                .await
                .map_err(SchedError::store)
                .and_then(|r| r);
            match result {
                Err(SchedError::Store(_)) => {
                    metrics.store_error();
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
