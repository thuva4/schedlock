//! Per-scheduler metrics. The embedding service owns the HTTP listener and access policy.
use std::{
    fmt::Write,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

const BOUNDS_MS: [u64; 8] = [10, 50, 100, 500, 1000, 5000, 30000, 300000];

#[derive(Default)]
struct Inner {
    claims: AtomicU64,
    polls: AtomicU64,
    poll_errors: AtomicU64,
    poll_micros: AtomicU64,
    active: AtomicU64,
    success: AtomicU64,
    failures: AtomicU64,
    timeouts: AtomicU64,
    lost: AtomicU64,
    errors: AtomicU64,
    renew_errors: AtomicU64,
    write_errors: AtomicU64,
    health: crate::Health,
    durations: [AtomicU64; 9],
    micros: AtomicU64,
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
    pub(crate) fn start(&self) -> Active {
        self.0.claims.fetch_add(1, Relaxed);
        self.0.active.fetch_add(1, Relaxed);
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
        self.0.health.unavailable();
        self.0.errors.fetch_add(1, Relaxed);
    }
    pub(crate) fn store_recovered(&self) {
        self.0.health.available();
    }
    pub(crate) fn lost(&self) {
        self.0.lost.fetch_add(1, Relaxed);
    }
    pub(crate) fn finish(&self, duration: Duration, success: bool, timed_out: bool) {
        let inner = &self.0;
        if timed_out {
            inner.timeouts.fetch_add(1, Relaxed);
        }
        let counter = if success {
            &inner.success
        } else {
            &inner.failures
        };
        counter.fetch_add(1, Relaxed);
        let index = BOUNDS_MS.partition_point(|bound| Duration::from_millis(*bound) < duration);
        inner.durations[index].fetch_add(1, Relaxed);
        inner.micros.fetch_add(duration.as_micros() as u64, Relaxed);
    }

    /// Prometheus text format 0.0.4. No IDs, payloads, errors or handler names are labels.
    pub fn prometheus(&self) -> String {
        let m = &self.0;
        let mut out = String::new();
        for (name, kind, counter) in [
            ("polls_total", "counter", &m.polls),
            ("renew_errors_total", "counter", &m.renew_errors),
            ("write_errors_total", "counter", &m.write_errors),
            ("poll_errors_total", "counter", &m.poll_errors),
            ("poll_microseconds_total", "counter", &m.poll_micros),
            ("claims_total", "counter", &m.claims),
            ("active", "gauge", &m.active),
            ("successes_total", "counter", &m.success),
            ("failures_total", "counter", &m.failures),
            ("timeouts_total", "counter", &m.timeouts),
            ("lease_losses_total", "counter", &m.lost),
            ("store_errors_total", "counter", &m.errors),
        ] {
            writeln!(
                out,
                "# TYPE schedlock_{name} {kind}\nschedlock_{name} {}",
                counter.load(Relaxed)
            )
            .unwrap();
        }
        let name = "schedlock_execution_seconds";
        writeln!(out, "# TYPE {name} histogram").unwrap();
        let mut count = 0;
        for (i, bucket) in m.durations.iter().enumerate() {
            count += bucket.load(Relaxed);
            let bound = BOUNDS_MS
                .get(i)
                .map(|b| (*b as f64 / 1000.).to_string())
                .unwrap_or_else(|| "+Inf".into());
            writeln!(out, "{name}_bucket{{le=\"{bound}\"}} {count}").unwrap();
        }
        writeln!(
            out,
            "{name}_sum {}\n{name}_count {count}",
            m.micros.load(Relaxed) as f64 / 1e6
        )
        .unwrap();
        out
    }
}
