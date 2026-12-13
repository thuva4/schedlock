<div align="center">

# schedlock

**Durable, leaderless async job scheduling for Rust backed by PostgreSQL or MariaDB.**

[![CI](https://github.com/thuva4/schedlock/actions/workflows/ci.yml/badge.svg)](https://github.com/thuva4/schedlock/actions/workflows/ci.yml)
[![Security & Drift](https://github.com/thuva4/schedlock/actions/workflows/scheduled.yml/badge.svg)](https://github.com/thuva4/schedlock/actions/workflows/scheduled.yml)
![Rust Edition 2024](https://img.shields.io/badge/rust-edition%202024-orange.svg)
![Backends](https://img.shields.io/badge/backends-PostgreSQL%2014%2B%20%7C%20MariaDB%2010.6%2B-336791.svg)
![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)

[Quickstart](#quickstart) · [Why schedlock?](#why-schedlock) · [Features](#features) · [Architecture](#architecture) · [Operations Guide](docs/OPERATIONS.md) · [Security](SECURITY.md)

</div>

---

Each replica runs the same named async handlers while your primary SQL database
stores schedules, retry state, event history, and renewable leases. Use the
built-in `MemoryStore` for local jobs and fast tests, or enable `postgres` or
`mariadb` for multi-pod production clusters.

> Read the [operations guide](docs/OPERATIONS.md) before deploying.
> The [security review](SECURITY.md) covers dependency findings and access controls.

## Why schedlock?

- **Fewer dependencies** — Run durable schedules directly on PostgreSQL or MariaDB
  instead of operating a separate Redis, RabbitMQ, or ZooKeeper cluster. Job state
  lives alongside application data in your existing backups.
- **Leaderless multi-pod coordination** — Every replica polls and claims due rows
  with `SKIP LOCKED` and renewable leases. **No scheduler leader election is
  required.**
- **Fenced at-least-once recovery** — Each attempt carries a unique lease token
  that fences stale renewals and final writes, paired with a stable
  `(job.id, job.scheduled_at)` key for downstream idempotency.
- **Production controls & visibility** — Pause, reschedule, cancel, or replay
  dead letters via `AdminStore`, export Prometheus metrics via `MetricsRegistry`,
  propagate W3C trace context via OpenTelemetry, and bound table growth with the
  retention runner.

## Architecture

```mermaid
flowchart LR
  P[Producers / Services] -->|insert, register_once, with_current_trace| DB[(PostgreSQL 14+ / MariaDB 10.6+<br/>triggers · queues · partitions · history)]
  DB <-->|SKIP LOCKED claims & lease renewals| W1[Replica Pod 1<br/>rev 1..N]
  DB <-->|SKIP LOCKED claims & lease renewals| W2[Replica Pod 2<br/>rev 1..N]
  W1 --> H[Named Async Handlers / Outbox]
  W2 --> H
  DB -.->|LISTEN / NOTIFY optional| W1
  DB -.->|LISTEN / NOTIFY optional| W2
```

| Crate | Purpose |
| --- | --- |
| [`schedlock`](crates/schedlock/Cargo.toml) | Application facade re-exporting core types and optional SQL stores (`postgres`, `mariadb`, `opentelemetry`) |
| [`schedlock-core`](crates/schedlock-core/Cargo.toml) | Scheduler runtime, domain model, retry/misfire logic, `JobStore`/`AdminStore`/`ClusterStore`, metrics, and `MemoryStore` |
| [`schedlock-postgres`](crates/schedlock-postgres/Cargo.toml) | SQLx PostgreSQL store with `LISTEN`/`NOTIFY` wakeups |
| [`schedlock-mariadb`](crates/schedlock-mariadb/Cargo.toml) | SQLx MariaDB/InnoDB store with queue guards |

## Features

- **Scheduling & timezones** — One-shots, delayed runs, fixed intervals, 5- and
  7-field cron expressions, and IANA timezones (`Trigger::cron_in_timezone`)
  stored in UTC with microsecond precision and configurable misfire policies.
- **Queues, partitions & priorities** — Named queues with cluster-wide active
  lease caps (`declare_queue`), four priority tiers (`Critical`, `High`,
  `Normal`, `Low`), static routing or elastic `with_dynamic_partitions`, and
  rolling-upgrade `revision` gating.
- **Resilience & protection** — Exponential retry backoff with equal jitter by default,
  `JobError::Permanent` vs `JobError::Transient`, per-handler concurrency/spacing
  limits and circuit breakers (`limit_handler`), `with_strict_handlers()`, and
  bounded shutdown/persistence budgets.
- **Optional transactional outbox** — `Scheduler::dispatcher` advances a source
  schedule and inserts a delivery job in one database transaction so broker
  publication stays decoupled from scheduling.
- **Administration & observability** — `AdminStore` lifecycle commands (`Pause`,
  `Resume`, `Reschedule`, `Cancel`, `Replay`, `Discard`), bounded
  `purge_completed_before` / `prune_history` / `run_retention`, `MetricsRegistry`
  Prometheus output, `queue_stats`, and `opentelemetry` span propagation.

## Requirements & Supported Stores

| Feature | Store / Capability | Supported Engine | Local Compose URL |
| --- | --- | --- | --- |
| Default (no features) | `MemoryStore` | In-process (tests & local jobs) | — |
| `postgres` | `PostgresStore` | PostgreSQL 14+ | `postgres://schedlock:schedlock@localhost:5432/schedlock` |
| `mariadb` | `MariaDbStore` | MariaDB 10.6+ with InnoDB | `mysql://schedlock:schedlock@localhost:3306/schedlock` |
| `opentelemetry` | `schedlock.execute` spans & trace propagation | OpenTelemetry 0.33 | — |

## Quickstart

### 1. Add the dependencies

Use Rust 1.94 or later. The example uses Tokio's multi-threaded runtime.

```toml
[dependencies]
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }

# In-memory store only:
schedlock = "0.2"

# Or enable PostgreSQL / MariaDB and OpenTelemetry:
# schedlock = { version = "0.2", features = ["postgres", "opentelemetry"] }
```

### 2. Run a job in memory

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
        async move {
            println!("{}", job.id);
            done.cancel();
            Ok(())
        }
    });

    store.insert(Trigger::once("hello", Utc::now())).await?;
    scheduler.run(stop).await
}
```

Save the code as `src/main.rs` in a new Rust application and run `cargo run`.

From a clone of this repository, run the [one-shot example](crates/schedlock/examples/once.rs):

```sh
cargo run -p schedlock --example once
```

The example schedules a greeting, waits for the handler, stops polling, and
checks that the trigger reached `Completed`. A service can keep a clone of
`CancellationToken` and call `cancel()` from its shutdown signal handler, then
await `Scheduler::run` to drain acquired work. Each cooperative handler has a
five-minute timeout by default; blocking operations need their own deadline.

### 3. Connect PostgreSQL or MariaDB

Start local databases with [Docker Compose](docker-compose.yml) (development
credentials only):

```sh
docker compose up -d --wait
```

**Version 0.2 requires a fresh schema.** If you use the built-in migrator,
give schedlock its own SQLx migration history.

Replace `MemoryStore` with the SQL store for your database. Run its migration
before starting workers.

```rust
let store = Arc::new(PostgresStore::connect(&url).await?);
store.migrate().await?;
```

```rust
let store = Arc::new(MariaDbStore::connect(&url).await?);
store.migrate().await?;
```

`connect()` sets a 5-second pool acquisition timeout and session-level
statement, lock, and idle-transaction timeouts (`30s`, `5s`, `15s`). Use
`connect_verified(url, max_connections)` in production for verified TLS and
writer checks, or `new(pool)` to supply an existing SQLx 0.9 pool with
equivalent limits. Use the store’s `sqlx` re-export to match its pool type.

If your application manages migrations, skip `migrate()`. Apply the
[PostgreSQL migration](crates/schedlock-postgres/migrations/0001_initial.sql)
or the [MariaDB migration](crates/schedlock-mariadb/migrations/0001_initial.sql)
once through your migration system. Each store exports the same SQL as `SCHEMA`.

### PostgreSQL wakeups

For queues that are often idle, enable notifications on every producer and
attach a listener to each scheduler. This example uses the default queue.

```rust
let store = Arc::new(
    PostgresStore::connect(&url).await?.with_wakeup_notifications(true),
);
let wakeup = store.wakeup("default")?;
let config = Config {
    poll_interval: std::time::Duration::from_secs(5),
    ..Config::default()
};
let mut scheduler = Scheduler::new(store, config)?.with_wakeup(wakeup);
```

After an empty sweep, the scheduler waits for a notification, the earliest
job deadline, or the five-second fallback, whichever comes first. A new
future job can move the deadline forward. If a notification is lost, the
fallback limits how long the scheduler sleeps. The default remains 250 ms.

Each listener needs a direct or session-pooled connection. For static
partitions, see the [replica example](crates/schedlock/examples/replica.rs).
For dynamic partitions, use queue-wide notifications as shown above.

## Schedules, Timezones & Misfires

Times are UTC with microsecond precision. `Trigger::once` accepts an instant,
`Trigger::delayed` adds a positive delay to a base time, and fixed intervals
advance from their original schedule even when handlers take time to run.

```rust
let now = Utc::now();
let tick = Trigger::interval("refresh", now, Duration::from_secs(60))
    .with_misfire(MisfirePolicy::SkipMissed)
    .with_grace(Duration::from_secs(5))
    .with_retry(
        RetryPolicy::exponential(Duration::from_secs(1), Duration::from_secs(30))
            .with_max_retries(3),
    );
store.insert(tick).await?;
store.insert(Trigger::cron("report", "0 9 * * MON-FRI", now)).await?;
store.insert(Trigger::cron("audit", "30 0 9 ? * MON 2027", now)).await?;
```

Cron schedules start strictly after the supplied base:

- **5 fields**: starts with minutes; Sunday is `0` or `7`.
- **7 fields**: adds seconds at the start and year at the end; Sunday is `1`.
  Use weekday names (`MON-FRI`) to avoid ambiguity.
- **Zoned cron**: use
  `Trigger::cron_in_timezone("report", "30 1 * * *", "Europe/London", now)?`.
  The scheduler stores the IANA zone with the expression and keeps occurrence
  timestamps in UTC. A fixed time in a spring DST gap runs at the first valid
  instant. A repeated fall-back time runs once at the earlier instant.
- **Parser**: powered by Croner. Six fields and aliases such as `@daily` are
  rejected.

Use `Trigger::with_priority(Priority::Critical | High | Normal | Low)` to
prioritize due jobs within each partition. Trigger validation rejects handler
names over 128 bytes or containing NUL bytes, and payloads over 1 MiB. Check
`err.is_retryable()` to distinguish transient store/deadlock errors from
permanent validation or duplicate errors.

The default grace period is one second. Beyond that period, the misfire policy
determines how a new occurrence handles missed ticks:

| Policy | Behaviour |
| --- | --- |
| `FireOnceNow` (default) | Run once, then resume after the claim time. |
| `SkipMissed` | Advance to the next future tick. A skipped one-shot completes. |
| `CatchUpAll` | Run every missed tick in order, one per claim. |

For a 60-second interval, a handler finishing after 90 seconds leaves the
60-second tick 30 seconds late. With five seconds of grace, `SkipMissed` waits
for second 120 while the other policies run the late tick immediately. If the
next run also takes 90 seconds, at second 180 `FireOnceNow` runs one late tick
and resumes at second 240, whereas `CatchUpAll` keeps second 180 pending and can
accumulate an unbounded backlog. A single trigger never holds overlapping valid
leases.

## Handlers, Retries & Protection

Use `register_with_context` for cancellation tokens and typed failures:

```rust
scheduler.register_with_context("parse", |ctx| async move {
    let Some(text) = ctx.job.payload.as_str() else {
        return Err(JobError::Permanent("expected text".into()));
    };
    let _ = text
        .parse::<u64>()
        .map_err(|_| JobError::Permanent("invalid number".into()))?;
    Ok(())
});
```

- `JobError::Permanent` routes directly to `DeadLetter`.
- Ordinary Rust errors propagated with `?` become `JobError::Transient`, storing
  their display text (map sensitive diagnostics to safe messages first).
- The simpler `register` method treats any returned error string as transient.
- Transient errors, timeouts, panics, and missing registrations use the retry
  policy: the backoff ceiling doubles from `base` up to `cap`, with built-in
  stores picking a uniform delay from half the ceiling to the full ceiling. Use
  `.with_retry_jitter(Jitter::None)` for deterministic retries. The default
  policy permits zero retries; exhaustion moves the trigger to `DeadLetter`.

### Protect a deployment

- Enable `scheduler.with_strict_handlers()` to stop on an unknown handler; the
  job stays leased until expiry so a compatible replica can reclaim it.
- Rate-limit and circuit-break a dependency per replica with
  `scheduler.limit_handler("parse", 4, Duration::from_millis(20), Some((5, Duration::from_secs(10))))?`:
  four concurrent calls, 20 ms start spacing, and a 10-second pause after five
  consecutive transient failures. Built-in stores skip throttled handlers and
  cap batches to available slots while letting other handlers share the batch.
  Use separate queues if a large throttled backlog slows scans.

## Multi-Pod Deployments & Leases

Run an active scheduler in each pod against the same writable database endpoint.
Each claim locks due rows, skips rows another pod has locked, and commits a
renewable lease. If a pod stops renewing, another compatible pod reclaims the
occurrence after expiry.

- See the [replica example](crates/schedlock/examples/replica.rs) and
  [rollout procedure](docs/OPERATIONS.md#run-multiple-pods).
- Use `register_once` with the same namespace, job, and trigger names on every
  replica; the first registration wins so restarts cannot reset a completed or
  paused schedule. Inspect state via `store.get(id)` and `store.owner(id)`.
- Each scheduler consumes one queue partition (or elastic partitions via
  `with_dynamic_partitions`). Use `declare_queue` to cap active leases across
  all partitions of a named queue. The default route is queue `default`,
  partition `0`, revision `1`, with no cluster cap. Workers handle jobs up to
  their declared revision during rolling upgrades.
- For decoupled publication to external brokers, use the
  [transactional outbox](docs/OPERATIONS.md#optional-transactional-outbox) via
  `Scheduler::dispatcher`.

## Delivery, Cancellation & Shutdown

A row lock protects each claim, and the transaction ends before the handler
starts. By default, each replica backs off to a 250 ms idle ceiling, runs up to
eight handlers, and renews 30-second leases every 10 seconds. Keep handlers
asynchronous so the runtime can renew leases.

- A confirmed lease loss or local expiry cancels `ctx.lease_lost` and
  `ctx.cancellation`, waits up to `with_cancellation_grace` (100 ms default),
  ignores the result, and aborts any remaining task. Execution timeouts follow
  the same grace window.
- On shutdown, `ctx.shutdown` and `ctx.cancellation` signal the handler to drain
  without cancelling `ctx.lease_lost`. Final-write retries continue renewing the
  lease while pending (default: 8 attempts or 30 seconds). Pass clones of the
  tokens to child tasks; blocking calls and external effects can outlive
  cancellation.
- **At-least-once delivery:** Deduplicate external effects with
  `(job.id, job.scheduled_at)`, which stays stable across retries and recovery.
- **Verified pools:** `PostgresStore::connect_verified(url, max_connections)` and
  `MariaDbStore::connect_verified(url, max_connections)` enforce verified TLS
  and check for read-only mode on connect and after 1 second of idle time,
  retiring sessions demoted mid-flight. Configure
  `with_persistence_limits(write, drain)` to bound each final write and total
  shutdown drain (default: 30s write, 340.1s drain).

## Operations, Retention & Observability

- **Administration (`AdminStore`)**: Pause, resume, reschedule, or cancel live
  work; inspect `list`, `dead_letters`, `history`, `store.get_by_key(&key)`, and
  `store.list_queue(&route, handler, after, limit)` before replaying or
  discarding. Run the [administration example](crates/schedlock/examples/operations.rs):
  ```sh
  cargo run -p schedlock --example operations
  ```
- **Retention**: Call `purge_completed_before(cutoff)` and `prune_history(cutoff)`
  in bounded batches, or spawn `run_retention(store, RetentionConfig::default(), stop)`.
  See [retention](docs/OPERATIONS.md#retention).
- **Metrics & Tracing**: Call `metrics()` before starting a scheduler, or share
  a `MetricsRegistry` across schedulers to serve `registry.prometheus()`. Use
  `store.queue_stats(&route).await?.prometheus()` for backlog, oldest due age,
  expired leases, and dead letters. Enable `opentelemetry` and call
  `trigger.with_current_trace()` inside producer spans to propagate trace context
  into `schedlock.execute` spans. Call `.with_history(false)` on a store to skip
  `schedlock_history` writes at high scale.
- **High throughput**: The
  [10,000 jobs/s capacity test](docs/OPERATIONS.md#sustained-throughput-test)
  uses each store's initial schema. Both schemas favor job writes over queue
  and handler listing speed.

## Verification & CI

Run `make check` for the same checks as CI. The two database commands also
require Docker. See [Contributing](CONTRIBUTING.md) for the regression test
policy and instructions for coverage and mutation tests.

```sh
make check
bash scripts/cluster.sh postgres
bash scripts/cluster.sh mariadb
```

Each workflow also supports a manual run from GitHub Actions.

| Workflow | Automatic trigger | Checks |
| --- | --- | --- |
| [CI](.github/workflows/ci.yml) | Pull requests and pushes to `main` | Formatting, Clippy, rustdoc, workspace tests, doctests, examples, the standalone Quickstart and capacity report tests |
| [Database tests](.github/workflows/integration.yml) | Code changes on pull requests and `main` | PostgreSQL 14 and 16, MariaDB 10.6 and 11.4 |
| [Compatibility](.github/workflows/compatibility.yml) | Code changes on pull requests and `main` | Feature combinations and public API changes. Pushes to `main` also test Linux ARM64, macOS and Windows. |
| [Nightly tests](.github/workflows/nightly.yml) | Daily at 02:17 UTC | 10,000 randomized cases per property and concurrency stress tests on memory, PostgreSQL and MariaDB |
| [Security & Drift](.github/workflows/scheduled.yml) | Dependency changes and Mondays at 06:00 UTC | Dependency advisories and the minimum Rust version. Weekly and manual runs also test stable and beta. |
| [Coverage](.github/workflows/coverage.yml) | Core changes on pull requests and `main`, Mondays at 05:00 UTC | Core line coverage (85% minimum). Weekly and manual runs also report coverage for each SQL store. |
| [Mutation tests](.github/workflows/mutations.yml) | Mondays at 03:00 UTC | Test whether changes to scheduling and lease logic cause test failures |
| [Recovery drills](.github/workflows/recovery.yml) | Mondays at 04:00 UTC | Database failover, Kubernetes rolling upgrades and pod recovery |
| [Benchmarks](.github/workflows/benchmarks.yml) | Tags matching `v*` | In-memory throughput, SQL load, bursts, sustained 10,000 jobs/s and Kubernetes capacity |
| [Release](.github/workflows/release.yml) | Tags matching `v*` | Run workspace and database tests and verify packaging. Only matching version tags publish to crates.io. |

To check a release candidate before tagging, run **Release** manually on the
candidate branch. This runs `make check`, tests both SQL backends and runs
`cargo publish --workspace --dry-run --locked`. Only a matching version tag
can start the publishing job and request crates.io credentials.

Benchmarks run independently of publishing. The Actions run contains a summary
and downloadable results for each benchmark. Select a suite and backend in
**Benchmarks** to repeat a measurement without creating a release. The
[`profile` suite](docs/OPERATIONS.md#profile-database-work-in-isolation)
measures PostgreSQL WAL bytes per job and MariaDB claim CPU time.
The `sustained` suite also runs these profiles.

See the [verification procedures](docs/OPERATIONS.md#verify-a-deployment) for
full reproduction steps.

## Documentation & Compatibility

| Guide | Covers |
| --- | --- |
| [Operations Guide](docs/OPERATIONS.md) | Schema setup, multi-pod rollouts, outbox, limits, retention, metrics, failover, and capacity drills |
| [PostgreSQL schema](crates/schedlock-postgres/migrations/0001_initial.sql) and [MariaDB schema](crates/schedlock-mariadb/migrations/0001_initial.sql) | Tables, constraints, indexes and the default queue |
| [Security Review](SECURITY.md) | Trust boundaries, deployment hardening, and reviewed `cargo-audit` findings |
| [Examples](crates/schedlock/examples) | `once.rs`, `replica.rs`, and `operations.rs` |

**API compatibility:** The supported application interface is the `schedlock`
facade. `Trigger`, `RetryPolicy`, `Update`, and new control/event enums are
non-exhaustive. Use constructors or builders and include wildcard match arms.
CI checks SemVer compatibility against the base revision and tests initial
schema creation and repeated calls to `migrate()`.

## License

Licensed under the [MIT License](LICENSE).
