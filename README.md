# schedlock

An async Rust scheduler for services that share a PostgreSQL or MariaDB database.
Each replica runs the same handlers. The database stores schedules, retries and
renewable leases. The default in-memory store is useful for tests and local jobs.

Read the [operations guide](docs/OPERATIONS.md) before upgrading or deploying.
The [security review](SECURITY.md) covers dependency findings and access controls.

## Run a job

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
are for local development. Use `new(pool)` to supply a configured SQLx pool.
The built-in migrator uses SQLx's migration history table. If the application
already manages migrations, apply the [PostgreSQL migrations](crates/schedlock-postgres/migrations)
or [MariaDB migrations](crates/schedlock-mariadb/migrations) in numerical
order through that system and omit `migrate()`. Both backends export `SCHEMA`
for a fresh database. A deployment with 0001 already applied needs only 0002.

Register the same handlers on all replicas. Insert each logical trigger once.
Constructors generate random IDs. If several replicas provision the same
schedule, assign a common, stable UUID to `trigger.id` and handle
`SchedError::Duplicate`. Inspect state, retries and the last failure with
`store.get(id)`. Completed and dead-letter rows remain available for inspection.

## Define a schedule

Times are UTC with microsecond precision. `Trigger::once` accepts an instant.
`Trigger::delayed` adds a positive delay to a base time. Fixed intervals
advance from their original schedule even when handlers take time to run.

```rust
let now = Utc::now();
let mut tick = Trigger::interval("refresh", now, Duration::from_secs(60));
tick.misfire = MisfirePolicy::SkipMissed;
tick.grace = Duration::from_secs(5);
tick.retry = RetryPolicy {
    max_retries: 3,
    base: Duration::from_secs(1),
    cap: Duration::from_secs(30),
};
store.insert(tick).await?;
store.insert(Trigger::cron("report", "0 9 * * MON-FRI", now)).await?;
store.insert(Trigger::cron("audit", "30 0 9 ? * MON 2027", now)).await?;
```

Cron schedules start strictly after the supplied base. Five fields start with
minutes and use Sunday 0 or 7. Seven fields add seconds at the start and a
year at the end, with Sunday 1. Use weekday names to avoid ambiguity.
The parser is Croner. Six fields and aliases such as `@daily` are rejected.

The default grace period is one second. Beyond that period, the policy
determines how a new occurrence handles missed ticks.

| Policy | Behaviour |
| --- | --- |
| `FireOnceNow` (default) | Run once, then resume after the claim time. |
| `SkipMissed` | Advance to the next future tick. A skipped one-shot completes. |
| `CatchUpAll` | Run every missed tick in order, one per claim. |

Handlers return `Result<(), String>` from the standard library. Handler errors,
timeouts, panics and missing registrations use the retry policy. The backoff
ceiling doubles from `base` up to `cap`. Built-in stores choose a uniform delay
from half the ceiling to the full ceiling. Use `.with_retry_jitter(Jitter::None)`
for deterministic retries. The default permits zero retries. Exhaustion moves
the trigger to `DeadLetter` and stops further occurrences.

## Delivery and recovery

A row lock protects each claim. The transaction ends before the handler starts.
Each replica polls every 250 ms by default, runs up to eight handlers, and
renews 30-second leases every 10 seconds. Workers must present the current
lease token before renewal or completion. Another replica can reclaim an
expired lease. Keep handlers asynchronous so the runtime can renew leases.

**Recovery provides at-least-once delivery.** A worker can crash after an
external effect and before it records completion. Deduplicate effects using
`(job.id, job.scheduled_at)`, which stays stable across retries and recovery.
Use a transaction or a downstream idempotency key for that check.

## Operate a scheduler

Use `Scheduler::with_resilience` to set the handler deadline, the deadline for
individual store calls, and the maximum polling backoff. Call `metrics()`
before starting the scheduler. Expose `metrics.prometheus()` through your
service. Enable the `opentelemetry` feature to emit a span for each attempt
through the application’s OpenTelemetry tracer provider.

All three stores implement `AdminStore`. Pause or reschedule waiting work,
cancel a live lease, and review history before replaying a dead letter.
Run the [administration example](crates/schedlock/examples/operations.rs).

```sh
cargo run -p schedlock --example operations
```

## API compatibility

The supported application interface is the `schedlock` facade. The 0.1 series
preserves existing public struct literals and required `JobStore` methods.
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
administration, retries and graceful shutdown. Separate CI jobs run database
failover drills, dependency checks and performance benchmarks. See the
[verification procedures](docs/OPERATIONS.md#verify-a-deployment).
