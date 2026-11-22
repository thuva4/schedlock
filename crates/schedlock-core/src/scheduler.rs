use crate::*;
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
}

impl Scheduler {
    /// # Errors
    /// Rejects zero capacity, invalid timing and heartbeats at or beyond expiry.
    pub fn new(store: Arc<dyn JobStore>, config: Config) -> Result<Self> {
        if config.concurrency == 0
            || config.poll_interval.is_zero()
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
        })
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
    /// Poll failures are logged and retried at the configured interval.
    ///
    /// # Errors
    /// Returns the first worker or persistence error after draining the replica.
    pub async fn run(self, stop: CancellationToken) -> Result<()> {
        let mut workers = JoinSet::new();
        let mut failure = None;
        let mut next_poll = Instant::now();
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
                    let batch = self.store.claim_due_triggers(free, self.config.lease_duration).await;
                    match batch {
                        Ok(claims) => {
                            for claim in claims {
                                let handler = self.handlers.get(&claim.job.handler).cloned();
                                let span = info_span!("schedlock.run", id = %claim.job.id,
                                    handler = %claim.job.handler, retries = claim.job.retries,
                                    scheduled_at = %claim.job.scheduled_at);
                                workers.spawn(execute(self.store.clone(), self.config, claim, handler, started)
                                    .instrument(span));
                            }
                        }
                        Err(err) => error!(%err, "claim failed"),
                    }
                    next_poll = Instant::now() + self.config.poll_interval;
                }
            }
        }
        while let Some(result) = workers.join_next().await {
            collect(result, &mut failure);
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

async fn execute(
    store: Arc<dyn JobStore>,
    config: Config,
    claim: Claim,
    handler: Option<Handler>,
    started: Instant,
) -> Result<()> {
    let lease = claim.lease;
    let mut deadline = started + config.lease_duration;
    if Instant::now() >= deadline {
        return Err(SchedError::LeaseLost);
    }
    // Dropping this set aborts the handler on lease loss or runtime cancellation.
    // The task boundary also isolates both synchronous and async handler panics.
    let mut task = JoinSet::new();
    task.spawn(
        async move {
            match handler {
                Some(handler) => handler(claim.job).await,
                None => Err(format!("unregistered handler: {}", claim.job.handler)),
            }
        }
        .in_current_span(),
    );
    let mut heartbeat = started + config.heartbeat_interval;
    let result = loop {
        tokio::select! {
            biased;
            _ = sleep_until(deadline) => return Err(SchedError::LeaseLost),
            Some(outcome) = task.join_next() => break outcome.unwrap_or_else(|err| Err(err.to_string())),
            _ = sleep_until(heartbeat) => {
                let sent = Instant::now();
                let renewal = tokio::time::timeout_at(deadline, store.extend_lease(lease, config.lease_duration)).await;
                match renewal {
                    Ok(Ok(())) => deadline = sent + config.lease_duration,
                    Ok(Err(SchedError::LeaseLost)) | Err(_) => return Err(SchedError::LeaseLost),
                    Ok(Err(err)) => warn!(%err, "heartbeat failed"),
                }
                heartbeat = sent + config.heartbeat_interval;
            }
        }
    };
    match result {
        Ok(()) => store.complete_trigger(lease).await,
        Err(err) => store.fail_trigger(lease, err).await,
    }
}
