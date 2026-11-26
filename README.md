# schedlock

An async Rust scheduler for services that share a PostgreSQL or MariaDB database.
Each replica runs the same handlers. The database stores schedules, retries and
renewable leases. The default in-memory store is useful for tests and local jobs.

## Run a job

With stable Rust installed, run the [one-shot example](crates/schedlock/examples/once.rs).

```sh
cargo run -p schedlock --example once
```

The example schedules a greeting, waits for the handler, stops polling and
checks that the trigger reached `Completed`. A service can keep a clone of
`CancellationToken` and call `cancel()` from its shutdown signal handler.
Await `Scheduler::run` to drain acquired work. A handler that never returns
can keep shutdown waiting. Apply a timeout inside the handler if needed.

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
already manages migrations, apply the [PostgreSQL schema](crates/schedlock-postgres/migrations/0001_triggers.sql)
or [MariaDB schema](crates/schedlock-mariadb/migrations/0001_triggers.sql)
through that system and omit `migrate()`. Both backends also export `SCHEMA`.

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
panics and missing registrations use the retry policy. Backoff doubles from
`base` up to `cap`. The default permits zero retries. Exhaustion moves the
trigger to `DeadLetter` and stops further occurrences.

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

## Verify

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
cargo test -p schedlock-postgres --test cluster -- --ignored
cargo test -p schedlock-mariadb --test cluster -- --ignored
```

The last two commands use Testcontainers and require Docker. They start
isolated databases. CI runs the same suite on PostgreSQL 14 and 16 and
MariaDB 10.6 and 11.4. It checks 100 distinct executions across ten schedulers,
then tests recovery, stale writes, retries and graceful shutdown.
