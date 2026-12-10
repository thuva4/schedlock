//! Per-scheduler metrics. The embedding service owns the HTTP listener and access policy.
use std::{
    fmt::Write,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

const BOUNDS_MS: [u64; 8] = [10, 50, 100, 500, 1000, 5000, 30000, 300000];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OutcomeKind {
    Succeeded,
    Transient,
    Permanent,
    Timeout,
    Panic,
    MissingHandler,
    LeaseLost,
    StoreError,
}

#[cfg(feature = "opentelemetry")]
impl OutcomeKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Transient => "transient",
            Self::Permanent => "permanent",
            Self::Timeout => "timeout",
            Self::Panic => "panic",
            Self::MissingHandler => "missing_handler",
            Self::LeaseLost => "lease_lost",
            Self::StoreError => "store_error",
        }
    }
}

struct Inner {
    route: RwLock<(String, u16)>,
    dynamic: std::sync::atomic::AtomicBool,
    owned: AtomicU64,
    error_threshold: AtomicU64,
    consecutive_errors: AtomicU64,
    claims: AtomicU64,
    polls: AtomicU64,
    poll_errors: AtomicU64,
    poll_micros: AtomicU64,
    active: AtomicU64,
    success: AtomicU64,
    failures: AtomicU64,
    transient_failures: AtomicU64,
    permanent_failures: AtomicU64,
    panics: AtomicU64,
    missing_handlers: AtomicU64,
    retries: AtomicU64,
    timeouts: AtomicU64,
    lost: AtomicU64,
    errors: AtomicU64,
    renew_errors: AtomicU64,
    write_errors: AtomicU64,
    health: crate::Health,
    durations: [AtomicU64; 9],
    micros: AtomicU64,
    lag_durations: [AtomicU64; 9],
    lag_micros: AtomicU64,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            route: RwLock::new(("default".into(), 0)),
            dynamic: Default::default(),
            owned: Default::default(),
            error_threshold: AtomicU64::new(1),
            consecutive_errors: Default::default(),
            claims: AtomicU64::default(),
            polls: AtomicU64::default(),
            poll_errors: AtomicU64::default(),
            poll_micros: AtomicU64::default(),
            active: AtomicU64::default(),
            success: AtomicU64::default(),
            failures: AtomicU64::default(),
            transient_failures: AtomicU64::default(),
            permanent_failures: AtomicU64::default(),
            panics: AtomicU64::default(),
            missing_handlers: AtomicU64::default(),
            retries: AtomicU64::default(),
            timeouts: AtomicU64::default(),
            lost: AtomicU64::default(),
            errors: AtomicU64::default(),
            renew_errors: AtomicU64::default(),
            write_errors: AtomicU64::default(),
            health: crate::Health::default(),
            durations: Default::default(),
            micros: AtomicU64::default(),
            lag_durations: Default::default(),
            lag_micros: AtomicU64::default(),
        }
    }
}

/// Clone this handle before starting the scheduler. All clones share the counters.
#[derive(Default, Clone)]
pub struct Metrics(Arc<Inner>);

pub(crate) struct Active(Arc<Inner>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Relaxed);
    }
}

impl Metrics {
    pub(crate) fn health(&self) -> crate::Health {
        self.0.health.clone()
    }
    pub(crate) fn set_route(&self, route: &crate::Route) {
        *self.0.route.write().unwrap() = (route.queue().to_owned(), route.partition());
    }
    pub(crate) fn set_dynamic(&self) {
        self.0.dynamic.store(true, Relaxed);
    }
    pub(crate) fn set_owned(&self, n: usize) {
        self.0.owned.store(n as u64, Relaxed);
    }
    pub(crate) fn set_threshold(&self, n: u32) {
        self.0.error_threshold.store(u64::from(n), Relaxed);
    }
    pub(crate) fn start(&self, retries: u32, lag: Duration) -> Active {
        let inner = &self.0;
        inner.claims.fetch_add(1, Relaxed);
        inner.active.fetch_add(1, Relaxed);
        if retries > 0 {
            inner.retries.fetch_add(1, Relaxed);
        }
        let index = BOUNDS_MS.partition_point(|bound| Duration::from_millis(*bound) < lag);
        inner.lag_durations[index].fetch_add(1, Relaxed);
        inner.lag_micros.fetch_add(lag.as_micros() as u64, Relaxed);
        Active(self.0.clone())
    }
    pub(crate) fn poll(&self, duration: Duration, error: bool) {
        self.0.polls.fetch_add(1, Relaxed);
        self.0
            .poll_micros
            .fetch_add(duration.as_micros() as u64, Relaxed);
        if error {
            self.0.poll_errors.fetch_add(1, Relaxed);
        }
    }
    pub(crate) fn renew_error(&self) {
        self.0.renew_errors.fetch_add(1, Relaxed);
        self.store_error();
    }
    pub(crate) fn write_error(&self) {
        self.0.write_errors.fetch_add(1, Relaxed);
        self.store_error();
    }
    pub(crate) fn store_error(&self) {
        if self.0.consecutive_errors.fetch_add(1, Relaxed) + 1
            >= self.0.error_threshold.load(Relaxed)
        {
            self.0.health.unavailable();
        }
        self.0.errors.fetch_add(1, Relaxed);
    }
    pub(crate) fn store_recovered(&self) {
        self.0.consecutive_errors.store(0, Relaxed);
        self.0.health.available();
    }
    pub(crate) fn lost(&self) {
        self.0.lost.fetch_add(1, Relaxed);
    }
    pub(crate) fn finish(&self, duration: Duration, outcome: OutcomeKind) {
        let inner = &self.0;
        match outcome {
            OutcomeKind::Succeeded => {
                inner.success.fetch_add(1, Relaxed);
            }
            OutcomeKind::Transient => {
                inner.failures.fetch_add(1, Relaxed);
                inner.transient_failures.fetch_add(1, Relaxed);
            }
            OutcomeKind::Permanent => {
                inner.failures.fetch_add(1, Relaxed);
                inner.permanent_failures.fetch_add(1, Relaxed);
            }
            OutcomeKind::Timeout => {
                inner.failures.fetch_add(1, Relaxed);
                inner.timeouts.fetch_add(1, Relaxed);
            }
            OutcomeKind::Panic => {
                inner.failures.fetch_add(1, Relaxed);
                inner.panics.fetch_add(1, Relaxed);
            }
            OutcomeKind::MissingHandler => {
                inner.failures.fetch_add(1, Relaxed);
                inner.missing_handlers.fetch_add(1, Relaxed);
            }
            OutcomeKind::LeaseLost | OutcomeKind::StoreError => {
                inner.failures.fetch_add(1, Relaxed);
            }
        }
        let index = BOUNDS_MS.partition_point(|bound| Duration::from_millis(*bound) < duration);
        inner.durations[index].fetch_add(1, Relaxed);
        inner.micros.fetch_add(duration.as_micros() as u64, Relaxed);
    }

    fn route_labels(&self) -> String {
        let route = self.0.route.read().unwrap();
        if self.0.dynamic.load(Relaxed) {
            return format!("queue=\"{}\",partition=\"dynamic\"", route.0);
        }
        format!("queue=\"{}\",partition=\"{}\"", route.0, route.1)
    }

    fn counters(m: &Inner) -> [(&'static str, &'static str, &AtomicU64); 18] {
        [
            ("polls_total", "counter", &m.polls),
            ("renew_errors_total", "counter", &m.renew_errors),
            ("write_errors_total", "counter", &m.write_errors),
            ("poll_errors_total", "counter", &m.poll_errors),
            ("poll_microseconds_total", "counter", &m.poll_micros),
            ("claims_total", "counter", &m.claims),
            ("active", "gauge", &m.active),
            ("owned_partitions", "gauge", &m.owned),
            ("successes_total", "counter", &m.success),
            ("failures_total", "counter", &m.failures),
            ("transient_failures_total", "counter", &m.transient_failures),
            ("permanent_failures_total", "counter", &m.permanent_failures),
            ("panics_total", "counter", &m.panics),
            ("missing_handlers_total", "counter", &m.missing_handlers),
            ("retries_total", "counter", &m.retries),
            ("timeouts_total", "counter", &m.timeouts),
            ("lease_losses_total", "counter", &m.lost),
            ("store_errors_total", "counter", &m.errors),
        ]
    }

    /// Prometheus text format 0.0.4. No IDs, payloads, errors or handler names are labels.
    pub fn prometheus(&self) -> String {
        let m = &self.0;
        let mut out = String::new();
        for (name, kind, counter) in Self::counters(m) {
            writeln!(
                out,
                "# TYPE schedlock_{name} {kind}\nschedlock_{name} {}",
                counter.load(Relaxed)
            )
            .unwrap();
        }
        writeln!(
            out,
            "# TYPE schedlock_poll_seconds_total counter\nschedlock_poll_seconds_total {}",
            m.poll_micros.load(Relaxed) as f64 / 1e6
        )
        .unwrap();
        write_histogram(
            &mut out,
            "schedlock_execution_seconds",
            None,
            &m.durations,
            &m.micros,
        );
        write_histogram(
            &mut out,
            "schedlock_start_lag_seconds",
            None,
            &m.lag_durations,
            &m.lag_micros,
        );
        out
    }
}

fn write_histogram(
    out: &mut String,
    name: &str,
    labels: Option<&str>,
    buckets: &[AtomicU64; 9],
    micros: &AtomicU64,
) {
    if labels.is_none() {
        writeln!(out, "# TYPE {name} histogram").unwrap();
    }
    let mut count = 0;
    for (i, bucket) in buckets.iter().enumerate() {
        count += bucket.load(Relaxed);
        let bound = BOUNDS_MS
            .get(i)
            .map(|b| (*b as f64 / 1000.).to_string())
            .unwrap_or_else(|| "+Inf".into());
        if let Some(l) = labels {
            writeln!(out, "{name}_bucket{{{l},le=\"{bound}\"}} {count}").unwrap();
        } else {
            writeln!(out, "{name}_bucket{{le=\"{bound}\"}} {count}").unwrap();
        }
    }
    if let Some(l) = labels {
        writeln!(
            out,
            "{name}_sum{{{l}}} {}\n{name}_count{{{l}}} {count}",
            micros.load(Relaxed) as f64 / 1e6
        )
        .unwrap();
    } else {
        writeln!(
            out,
            "{name}_sum {}\n{name}_count {count}",
            micros.load(Relaxed) as f64 / 1e6
        )
        .unwrap();
    }
}

/// Combines metrics from multiple schedulers in one process into a single
/// Prometheus 0.0.4 exposition document labeled by `queue` and `partition`.
#[derive(Clone, Default)]
pub struct MetricsRegistry(Arc<RwLock<Vec<Metrics>>>);

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, metrics: Metrics) {
        let mut list = self.0.write().unwrap();
        if !list.iter().any(|other| Arc::ptr_eq(&other.0, &metrics.0)) {
            list.push(metrics);
        }
    }

    /// Render all registered schedulers with `queue` and `partition` labels and
    /// a single `# TYPE` header per metric family.
    pub fn prometheus(&self) -> String {
        // Sum disjoint workers sharing one label set, including histogram buckets.
        let mut groups = std::collections::BTreeMap::<String, Metrics>::new();
        for worker in self.0.read().unwrap().iter() {
            let group = groups.entry(worker.route_labels()).or_default();
            for ((_, _, to), (_, _, from)) in Metrics::counters(&group.0)
                .into_iter()
                .zip(Metrics::counters(&worker.0))
            {
                to.fetch_add(from.load(Relaxed), Relaxed);
            }
            fn values(m: &Inner) -> Vec<&AtomicU64> {
                let mut items = [&m.micros, &m.lag_micros].to_vec();
                items.extend(&m.durations);
                items.extend(&m.lag_durations);
                items
            }
            for (to, from) in values(&group.0).into_iter().zip(values(&worker.0)) {
                to.fetch_add(from.load(Relaxed), Relaxed);
            }
        }
        let entries: Vec<_> = groups.into_iter().map(|(labels, m)| (m, labels)).collect();
        if entries.is_empty() {
            return String::new();
        }
        let mut out = String::new();
        for (idx, (name, kind, _)) in Metrics::counters(&entries[0].0.0).into_iter().enumerate() {
            writeln!(out, "# TYPE schedlock_{name} {kind}").unwrap();
            for (metrics, labels) in &entries {
                let (_, _, counter) = Metrics::counters(&metrics.0)[idx];
                writeln!(
                    out,
                    "schedlock_{name}{{{labels}}} {}",
                    counter.load(Relaxed)
                )
                .unwrap();
            }
        }
        writeln!(out, "# TYPE schedlock_poll_seconds_total counter").unwrap();
        for (metrics, labels) in &entries {
            writeln!(
                out,
                "schedlock_poll_seconds_total{{{labels}}} {}",
                metrics.0.poll_micros.load(Relaxed) as f64 / 1e6
            )
            .unwrap();
        }
        writeln!(out, "# TYPE schedlock_execution_seconds histogram").unwrap();
        for (metrics, labels) in &entries {
            write_histogram(
                &mut out,
                "schedlock_execution_seconds",
                Some(labels),
                &metrics.0.durations,
                &metrics.0.micros,
            );
        }
        writeln!(out, "# TYPE schedlock_start_lag_seconds histogram").unwrap();
        for (metrics, labels) in &entries {
            write_histogram(
                &mut out,
                "schedlock_start_lag_seconds",
                Some(labels),
                &metrics.0.lag_durations,
                &metrics.0.lag_micros,
            );
        }
        out
    }
}
