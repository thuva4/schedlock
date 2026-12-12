# schedlock

An async Rust scheduler for services that share a PostgreSQL or MariaDB database.
Each replica runs the same handlers. The database stores schedules, retries and
renewable leases. The default in-memory store is useful for tests and local jobs.

Read the [operations guide](docs/OPERATIONS.md) before upgrading or deploying.
The [security review](SECURITY.md) covers dependency findings and access controls.

## Run a job

```rust
use schedlock::*;
use std::sync::Arc;
#[tokio::main]
async fn main() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let mut scheduler = Scheduler::builder(store.clone()).build()?;
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("hello", move |job| {
        let done = done.clone();
        async move { println!("{}", job.id); done.cancel(); Ok(()) }
    });
    store.insert(Trigger::once("hello", Utc::now())).await?;
    scheduler.run(stop).await
}
```

With stable Rust installed, run the [one-shot example](crates/schedlock/examples/once.rs).

```sh
cargo run -p schedlock --example once
```

The example schedules a greeting, waits for the handler, stops polling and
checks that the trigger reached `Completed`. A service can keep a clone of
`CancellationToken` and call `cancel()` from its shutdown signal handler.
Await `Scheduler::run` to drain acquired work. Each cooperative handler has a
five-minute timeout by default. Blocking operations need their own deadline.

## Use a durable store

Enable `postgres`, `mariadb`, or both on the `schedlock` crate. In the example,
replace the construction of `MemoryStore` with one of these blocks.

| Feature | Supported database | Compose URL |
| --- | --- | --- |
| `postgres` | PostgreSQL 14+ | `postgres://schedlock:schedlock@localhost:5432/schedlock` |
| `mariadb` | MariaDB 10.6+ with InnoDB | `mysql://schedlock:schedlock@localhost:3306/schedlock` |

```rust
let store = Arc::new(PostgresStore::connect(&url).await?);
store.migrate().await?;
```

```rust
let store = Arc::new(MariaDbStore::connect(&url).await?);
store.migrate().await?;
```

Use `docker compose up -d --wait` for the local databases. The Compose credentials
are for local development. `connect()` sets a 5-second pool acquisition timeout and
session-level statement, lock, and idle-transaction timeouts (`30s`, `5s`, `15s`).
Use `new(pool)` to supply a configured SQLx pool with equivalent limits.
The built-in migrator uses SQLx's migration history table. If the application
already manages migrations, apply the [PostgreSQL migrations](crates/schedlock-postgres/migrations)
or [MariaDB migrations](crates/schedlock-mariadb/migrations) in numerical
order through that system and omit `migrate()`. Both backends export `SCHEMA`
for a fresh database. Apply all missing migrations through 0006.

## Run multiple pods

Run an active scheduler in each pod. **No scheduler leader election is required.**
All pods use the same writable database endpoint. Each claim locks due rows,
skips rows another pod has locked and commits a renewable lease. If a pod
stops renewing, another compatible pod can claim the occurrence after expiry.

See the [replica example](crates/schedlock/examples/replica.rs) and
[rollout procedure](docs/OPERATIONS.md#run-multiple-pods). Use `register_once`
with the same namespace, job and trigger names on every replica. The first
registration wins. A restart cannot reset a completed or paused schedule.
Use `store.get(id)` to inspect the stored definition and `store.owner(id)`
to identify the current worker.

Each scheduler consumes one queue partition. Use `declare_queue` to cap active
leases across all partitions of a named queue. The default route is queue
`default`, partition 0, revision 1, with no cluster cap. A worker handles jobs
up to its declared revision. During an upgrade, older workers leave newer
jobs pending until an eligible worker is available.

For separate execution or broker publishing, use the
[transactional outbox](docs/OPERATIONS.md#optional-transactional-outbox).
You supply the publisher handler and broker client.

## Define a schedule

Times are UTC with microsecond precision. `Trigger::once` accepts an instant.
`Trigger::delayed` adds a positive delay to a base time. Fixed intervals
advance from their original schedule even when handlers take time to run.

```rust
let now = Utc::now();
let tick = Trigger::interval("refresh", now, Duration::from_secs(60))
    .with_misfire(MisfirePolicy::SkipMissed)
    .with_grace(Duration::from_secs(5))
    .with_retry(RetryPolicy::exponential(Duration::from_secs(1), Duration::from_secs(30))
        .with_max_retries(3));
store.insert(tick).await?;
store.insert(Trigger::cron("report", "0 9 * * MON-FRI", now)).await?;
store.insert(Trigger::cron("audit", "30 0 9 ? * MON 2027", now)).await?;
```

Cron schedules start strictly after the supplied base. Five fields start with
minutes and use Sunday 0 or 7. Seven fields add seconds at the start and a
year at the end, with Sunday 1. Use weekday names to avoid ambiguity.
To run a fixed local time, use
`Trigger::cron_in_timezone("report", "30 1 * * *", "Europe/London", now)?`.
The scheduler stores the IANA zone with the expression and keeps occurrence
timestamps in UTC. A fixed time in the spring gap runs at the first valid
instant. A repeated fixed time runs once at the earlier instant. Upgrade
all consumers before submitting zoned expressions.

The parser is Croner. Six fields and aliases such as `@daily` are rejected.

Use `Trigger::with_priority(Priority::Critical | High | Normal | Low)` to
prioritize due jobs within each partition. Trigger validation rejects handler
names over 128 bytes or containing NUL bytes, and payloads over 1 MiB.
Check `err.is_retryable()` to distinguish transient store/deadlock errors from
permanent validation or duplicate errors.

The default grace period is one second. Beyond that period, the policy
determines how a new occurrence handles missed ticks.

| Policy | Behaviour |
| --- | --- |
| `FireOnceNow` (default) | Run once, then resume after the claim time. |
| `SkipMissed` | Advance to the next future tick. A skipped one-shot completes. |
| `CatchUpAll` | Run every missed tick in order, one per claim. |

For a 60-second interval, a handler finishing after 90 seconds leaves the
60-second tick 30 seconds late. The next claim checks grace. With five seconds
of grace, `SkipMissed` waits for second 120. Both other policies run the late
tick immediately. If the next run also takes 90 seconds, at second 180
`FireOnceNow` runs one late tick and resumes at second 240. `CatchUpAll`
keeps the tick at second 180 pending and can accumulate an unbounded backlog.
A single trigger never runs overlapping valid leases.

Use `register_with_context` for cancellation and typed failures.

```rust
scheduler.register_with_context("parse", |ctx| async move {
    let Some(text) = ctx.job.payload.as_str() else {
        return Err(JobError::Permanent("expected text".into()));
    };
    let _ = text.parse::<u64>()
        .map_err(|_| JobError::Permanent("invalid number".into()))?;
    Ok(())
});
```

Permanent errors go directly to `DeadLetter`. Ordinary Rust errors propagated
with `?` become `JobError::Transient`. Their display text is stored. Map
sensitive diagnostics to safe messages first. The existing `register` method
treats a returned error string as transient. Transient errors,
timeouts, panics and missing registrations use the retry policy. The backoff
ceiling doubles from `base` up to `cap`. Built-in stores choose a uniform delay
from half the ceiling to the full ceiling. Use `.with_retry_jitter(Jitter::None)`
for deterministic retries. The default permits zero retries. Exhaustion moves
the trigger to `DeadLetter` and stops further occurrences.

### Protect a deployment

Enable `scheduler.with_strict_handlers()` to stop on an unknown handler.
The job stays leased until expiry, when a compatible replica can reclaim it.
To limit a dependency on each replica, call
`scheduler.limit_handler("parse", 4, Duration::from_millis(20), Some((5, Duration::from_secs(10))))?`.
This allows four concurrent calls, spaces starts by 20 ms and pauses new calls
for 10 seconds after five consecutive transient failures. The built-in stores
skip throttled handlers and limit each batch to the available slots for
each handler. Other handlers can share the batch. Use separate queues if
a large throttled backlog slows scans.

## Delivery and recovery

A row lock protects each claim. The transaction ends before the handler starts.
Each replica backs off to a 250 ms idle ceiling by default, runs up to eight handlers, and
renews 30-second leases every 10 seconds. Workers must present the current
lease token before renewal or completion. Another replica can reclaim an
expired lease. Keep handlers asynchronous so the runtime can renew leases.

A transient renewal error triggers retries within the existing lease. A
confirmed loss or local expiry cancels `ctx.lease_lost` and `ctx.cancellation`.
The runtime gives the handler a configurable cancellation grace period
(100 ms by default, set via `with_cancellation_grace`) to observe cancellation,
ignores its result and aborts any remaining task. Execution timeouts also cancel
`ctx.cancellation` and wait for that grace window before aborting. On shutdown,
`ctx.shutdown` and `ctx.cancellation` signal the handler to drain without
cancelling `ctx.lease_lost`. A handler that returns success during shutdown
still needs a valid lease, and final-write retries continue renewing the lease
while the write is pending. The default limit is eight attempts or 30 seconds,
whichever comes first. The tokens also signal the end of an attempt. Pass a
clone to child tasks. Blocking calls and external effects can outlive
cancellation.

**Recovery provides at-least-once delivery.** A worker can crash after an
external effect and before it records completion. Deduplicate effects using
`(job.id, job.scheduled_at)`, which stays stable across retries and recovery.
Use a transaction or a downstream idempotency key for that check.

## Operate a scheduler

Use `Scheduler::with_resilience` to set the handler deadline, the deadline for
individual store calls, and the maximum polling backoff. Call `metrics()`
before starting the scheduler, or register multiple schedulers into a
`MetricsRegistry` for a single labeled Prometheus endpoint. Expose
`metrics.prometheus()` or `registry.prometheus()` through your service. Enable
the `opentelemetry` feature to emit an attributed `schedlock.execute` span for
each attempt through the application’s OpenTelemetry tracer provider. Call
`.with_history(false)` on a store to skip `schedlock_history` writes at high
scale.

All three stores implement `AdminStore`. Pause or reschedule waiting work,
cancel a live lease, and review history before replaying a dead letter.
Call `purge_completed_before(cutoff)` in bounded batches to remove completed
one-off jobs. This preserves registration keys, dead letters and history.
Use `prune_history` separately. See [retention](docs/OPERATIONS.md#retention).

Run the [administration example](crates/schedlock/examples/operations.rs).

```sh
cargo run -p schedlock --example operations
```

## High throughput

The optional [10,000 jobs/s capacity test](docs/OPERATIONS.md#sustained-throughput-test)
checks durable completions over 60 seconds and includes drain time. It uses
four static partitions, batched inserts, batched handler writes and batched
completions. The optional SQL profiles trade slower administrative queries
for less index maintenance. Standard migrations keep all indexes.

## Production controls

Use `PostgresStore::connect_verified(url, max_connections)` or
`MariaDbStore::connect_verified(url, max_connections)` with a nonzero pool
size and a trusted server certificate. The regular `connect` method honors
the URL TLS policy. Both constructors check for read-only mode on connection
and after at least one second of idle time. If a busy session becomes
read-only, a store write can fail. The store retires that session.

- Set `with_persistence_limits(write, drain)` to bound each final result and
  the entire shutdown. Writes default to 30 seconds. The default drain covers
  execution, cancellation grace, two store calls and final persistence
  (340.1 seconds with default settings). Fatal persistence errors
  stop admission and initiate drain. Reconcile uncertain effects by occurrence ID.
- Use `store.get_by_key(&key)` and `store.list_queue(&route, handler, after, limit)`
  for administration. Use `store.queue_stats(&route).await?.prometheus()` for
  backlog, oldest due age, expired leases and dead letters.
- With the `opentelemetry` feature, call `trigger.with_current_trace()` inside
  the producer span to propagate trace context through storage and dispatch.
- Apply migrations through 0008 before starting these workers. See the
  [operations guide](docs/OPERATIONS.md) for deployment and rollback.

## API compatibility

The supported application interface is the `schedlock` facade. Before the first 0.1.0
release, `Trigger`, `RetryPolicy` and `Update` became non-exhaustive. Migrate
struct literals to constructors and builders. Custom stores must handle
`Update::Permanent` and allow for future variants. The required `JobStore`
methods retain their signatures.
`AdminStore` is a separate extension for stores that support operations.
New control and event enums are non-exhaustive. Include a wildcard arm in
downstream matches. Keep database migrations in sequence. CI checks public
API compatibility against the previous main revision or pull request base
and upgrades populated databases from the original schema.

## Verify

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --locked -p schedlock-core --all-features --test contract --test resilience --test otel
cargo test -p schedlock-postgres --test cluster -- --ignored
cargo test -p schedlock-mariadb --test cluster -- --ignored
```

The last two commands use Testcontainers and require Docker. They start
isolated databases. CI runs the same suite on PostgreSQL 14 and 16 and
MariaDB 10.6 and 11.4. It checks 100 distinct executions across ten schedulers,
upgrades the original schema, isolates a corrupt row, and tests recovery,
administration, retries and graceful shutdown.

Pushes and pull requests run three jobs. The Rust job checks the API,
dependencies and benchmarks. Each database job runs both versions, failover
drills, capacity tests and Kubernetes tests. Only manual runs include the
sustained 10,000 jobs/s test on both databases. The Kubernetes
tests roll three pods, reduce the deployment to two pods and require at
least 500 completed jobs/s. They report whether the two pods reach 1,000/s. See the
[verification procedures](docs/OPERATIONS.md#verify-a-deployment).
