# Operating schedlock 0.1

## Deploy and upgrade

Use one writable database endpoint for every replica. Register the same named
handlers everywhere. Decide how the application will deduplicate each effect.
Keep the same UUID and scheduled instant across retries and recovery.

1. Back up the scheduler tables and the SQLx migration history. Verify that the
   backup can be restored to an isolated database.
2. For a first upgrade from schema 0001 or 0002, drain and stop legacy workers.
   They can ignore queue, revision or pause restrictions. Start rolling application
   upgrades only after all workers understand migration 0003.
3. Apply the schema with a migration account. For a dedicated SQLx migration
   history, run `store.migrate().await?`. For an existing application migration
   system, apply the database-specific SQL files in order. Use one method only.
4. Apply missing migrations in order. Migration 0002 adds controls and history.
   Migration 0003 adds queue policies, a unique schedule key, owner and routing
   columns, and an indexed, generated due time. Existing triggers use the default
   route and have no registration key. Keep using their IDs. A new key creates
   a separate schedule. Migration 0004 adds an indexed completion timestamp.
   Existing completed rows begin their retention period at migration time.
   Budget time, disk space and locks for the table rewrite. Apply 0004 before
   starting this build. If 0003 workers remain active during the migration,
   backfill any completed rows with a null timestamp after those workers drain.
   Use the current database time in UTC. Migration 0005 drops the legacy
   `schedlock_expiry` index, adds partial/covering indexes for due claims, active
   leases, and state filtering, and optimizes retention scans. Migration 0006
   adds the `priority` column (`SMALLINT DEFAULT 2`), updates `schedlock_due` to
   order by `(queue_name, partition_id, priority, due_at, id)`, and creates
   `schedlock_partitions` for dynamic partition leasing. Migration 0007 replaces
   `schedlock_ready` with `schedlock_revision`. Apply it before upgrading the
   workers. MariaDB revision 1 claims reference the new index by name. Retain
   the new index on rollback. Check custom queries for legacy index hints.
   The index isolates revision 1 from newer work. Revision 2 and later still
   filter older compatible revisions in priority order. For large incompatible
   backlogs use different queues or partitions during rollout.
   Apply migration 0008 before upgrading workers. It adds indexes for queue
   pagination, handler lookup and dead letters. MariaDB also adds a virtual
   handler key and a queue guard table. Grant workers SELECT on the guard
   table. Budget extra disk space and index maintenance for these lookups.

   **Large databases.** Rehearse DDL with a copy of production data. Standard
   PostgreSQL index builds block writes. With an external migrator, run `CREATE INDEX CONCURRENTLY` (e.g.
   building `schedlock_due_v2` concurrently and swapping/dropping the old index),
   and backfill large columns in bounded primary-key batches before adding
   constraints `NOT VALID` + `VALIDATE CONSTRAINT`. On MariaDB 10.6+, add
   nullable or constant-default columns with `ALGORITHM=INSTANT` where supported
   and add secondary indexes with `ALGORITHM=INPLACE, LOCK=NONE`. Always verify
   the schema matches the migrations before recording SQLx migration history.
5. Confirm that all existing IDs, states, payloads and due times remain intact.
   Run a canary one-shot and verify a Claimed event followed by Succeeded.
6. Start the remaining replicas. Use a runtime role with SELECT, INSERT and
   UPDATE on the trigger table, plus SELECT and INSERT on the history table.
   Grant SELECT on `schedlock_queues` and the UPDATE privilege needed for
   locking reads. Queue provisioning also needs INSERT. Grant PostgreSQL
   sequence USAGE for history inserts. Give retention jobs
   DELETE on history separately. Restrict administration in the application.

SQLx checks migration checksums. Never edit applied migrations. MariaDB can
commit DDL independently. After a partial migration, stop workers and compare
the actual schema with all migration files before restoring or completing the
upgrade. Do not clear a dirty migration marker without verifying the schema.

Before using zoned cron schedules, upgrade every worker that can claim them.
The serialized cron expression includes a `CRON_TZ=Area/Location` prefix.
Older workers can quarantine those expressions. Use revision gating or a
separate queue during rollout. For consistent daylight saving rules, deploy
the same time zone data on all replicas. Test local schedules at transitions.

**Rollback.** Stop new replicas first. Export the control and history records.
An older worker can execute paused work. Restore the pre-upgrade backup into
an isolated database, reconcile work completed since backup and verify pending
jobs before redirecting traffic. Preserve the original database for investigation.
Never assume that restoring scheduler state rolls back external effects.

## Run multiple pods

1. Use a single fenced database writer. The database service handles promotion.
   All scheduler pods claim work concurrently. No pod has a leadership role.
2. Follow the [replica example](../crates/schedlock/examples/replica.rs).
   Inject `POD_UID` from `metadata.uid` through the Kubernetes downward API.
   Configure `Worker::new` with this identity. The owner field is diagnostic.
   Only the current lease token can renew or complete the occurrence.
3. Declare a named queue once or repeat the same declaration at startup.
   Set its maximum active leases to zero for unlimited access. A conflicting
   declaration fails. To change policy, provision a new queue and drain the old
   queue. Use `Config::concurrency` to limit each scheduler separately.
4. Assign each job to a stable partition (`0..partition_count`). For static
   routing, run at least two compatible consumers per partition in separate
   failure domains. For elastic worker pools, call
   `scheduler.with_dynamic_partitions(store, partition_count, max_partitions)?`
   so replicas automatically acquire, renew, and rebalance partition leases
   through `schedlock_partitions`, and release them cleanly on shutdown.
   Built-in stores check the assignment token under a database lock before
   accepting a dynamic claim. A stale worker refreshes its assignment. Use
   unique worker names and the same underlying store for claims and ownership.
   Idle sweeps poll each assigned partition separately. Limit each replica's
   share and measure poll traffic when increasing partition counts. Claims
   hold a shared lock on the assignment. Rebalancing reads assignments
   under shared locks and needs exclusive locks only on the assignments
   it changes or renews. Other partitions can continue claiming work.
   Limited queues serialize admission across all partitions. MariaDB locks on
   the queue can delay inserts into that queue during foreign key validation.
   For MariaDB, use the optional guard procedure below to avoid this conflict.
   Reserve caps for dependencies that require them. A cap bounds live
   leases. A stale process can still perform external work after losing its
   lease, so deduplicate each effect.
   To minimize idle polling latency without increasing database QPS, attach a
   push `Wakeup` source via `scheduler.with_wakeup(wakeup)` (for PostgreSQL,
   enable `PostgresStore::with_wakeup_notifications(true)` and pass
   `store.wakeup(queue)?`).
5. Use `ScheduleKey::new(namespace, job, trigger)` for shared schedules.
   The names are case-sensitive. The first valid registration owns the key,
   including its route and definition. Repeated calls return its ID. Check the
   stored definition for configuration drift and use explicit administration
   to reschedule. Use `insert_batch` for independent, uniquely identified jobs.
6. Before calling `run`, clone `scheduler.health()` and serve its state through
   the application probes. Liveness covers polling, backoff and drain. Readiness
   requires a successful poll, clears on a store failure or drain, and recovers
   on subsequent successful store operations even while worker slots are full.
   Set `with_readiness_threshold(nonzero_count)` to tolerate isolated errors
   or set the Kubernetes probe failure threshold. Draining always clears readiness.
   Track saturation with the active gauge.
7. Start a rolling update with compatible readers first. Revision 2 workers
   must also handle revision 1. Start submitting revision 2 jobs only when a
   compatible pool is ready. For rollback, stop producing revision 2 work and
   drain it before removing the last compatible worker. For incompatible
   handlers, use separate queues.
8. On Unix, use `run_until_sigterm()` or wire the service's own shutdown signal
   to the cancellation token. The Unix helper handles SIGTERM and SIGINT.
   Set the termination grace period above the drain timeout. The drain clock
   starts on cancellation, including time spent waiting for an active claim. Allow for an extra
   pod during rolling updates when sizing the shared connection budget.

For short jobs, enable `with_completion_batching()`. A scheduler groups up
to 128 successful writes per transaction and validates every lease under lock.
Failures and renewals use individual writes. A failed transaction can cause
several retries. Use a lease duration comfortably above the store timeout.
The scheduler polls immediately after receiving work, then doubles its idle
delay with jitter up to the configured ceiling.

## Queue admission and isolation

Both SQL stores select candidates in one statement per partition.
PostgreSQL probes each priority in order, limiting each probe to the
remaining capacity. MariaDB scans four index ranges in order with one
batch limit. Both skip locked jobs. Transaction control, queue admission,
partition validation and writes require additional calls. A sustained
critical backlog can starve lower priorities.

With `limit_handler`, each built-in store excludes busy handlers and uses
a snapshot of available slots for the batch. A handler with nonzero spacing
can start at most one job per batch. Other handlers can fill remaining slots.
Jobs that exceed a limit keep their state and retry budget. The store may
return a short batch. A breaker that opens during the claim does not revoke
admissions already in progress. Separate queues avoid scanning a large
backlog of excluded handlers.

Custom stores default to one job per gated poll. The default
`claim_with_context` pauses claims while a gate is closed. To support
batches, filter `Worker::excluded_handlers()`, create a fresh
`Worker::handler_admission()` check per transaction attempt and apply it
before persisting each lease. Then return true from
`JobStore::supports_handler_batches()`.

### MariaDB queue guards

By default the database uses the existing queue row for coordination.
To isolate admission, renewal and rebalancing from insert foreign-key
checks, upgrade all replicas through migration 0008 and drain consumers
of the selected queue. With the queue idle, insert one persistent guard
using the provisioning account. For example, for a queue named reports,
run the following statement once.

```sql
INSERT INTO schedlock_queue_guards(name) VALUES ('reports');
```

Restart consumers together. Every replica checks this table in the
transaction. Do not change guard membership while workers are active.
Before rolling back to workers that lock the original queue row, drain
consumers again and remove the selected guard. Admission still serializes
within a capped queue.

## Optional transactional outbox

By default, workers execute handlers directly. To separate scheduling from
publication, declare a destination queue and create a dispatcher with
`Scheduler::dispatcher(store, config, destination)?.with_worker(source_worker)`.
Use different queues for the source and destination. Only dispatchers should
consume the source. Do not configure forwarding cycles.

A dispatcher advances the leased schedule and inserts a one-shot delivery in
one transaction. Source success means the handoff committed. It gives no
guarantee about delivery downstream. The destination inherits the handler,
scheduled time and retry policy. The new payload contains `trigger_id` and
`payload`. The 1 MiB limit applies to the encoded source payload, including
JSON escapes. The scheduler adds 64 bytes for the outbox envelope. Upgrade
destination workers before forwarding payloads near this limit. Older workers
can quarantine deliveries larger than 1 MiB. Keep destination capacity separate
from the dispatch limit.

Run a normal scheduler on the destination. Register a handler that executes
the work or submits it through your broker client and awaits acknowledgement.
Use the delivery job ID as the publication key. A lost acknowledgement can
cause another publication. Consumers must deduplicate effects. Inspect
destination history and dead letters for publication failures. Broker setup,
acknowledgement semantics and consumer tests depend on the application.

## Set operating limits

| Setting | Default | Operational effect |
| --- | --- | --- |
| `Config::concurrency` | 8 | Maximum workers per scheduler |
| `Config::poll_interval` | 250 ms | Maximum idle polling interval |
| `Config::lease_duration` | 30 s | A stale owner loses the right to write at expiry |
| `Config::heartbeat_interval` | 10 s | Renew while a handler runs |
| `Resilience::execution_timeout` | 300 s | Drop an overdue cooperative future and apply its retry policy |
| `Resilience::store_timeout` | 5 s | Bound each scheduler store call, including pool wait |
| `Resilience::max_poll_backoff` | 30 s | Maximum failed-poll delay, at least the normal poll interval |

Size the pool for peak claims, renewals and completions across all replicas.
Leave room for administrative and database maintenance connections. `connect()`
applies a 5-second acquire timeout and server-side statement, lock, and
idle-transaction timeouts (`30s`, `5s`, `15s`); configure equivalent session
timeouts when supplying a custom pool via `new(pool)`. Both SQL stores expose
`pool_options()` so callers can set `max_connections`, `idle_timeout` and
`max_lifetime` while retaining the session settings. Use verified TLS, a
writer-only endpoint and platform TCP keepalives. For a pool with verified
TLS and hostname validation use `connect_verified(url, max_connections)`.
The constructor overrides weaker URL modes. Both connection helpers reject
new sessions reporting read-only mode. On checkout, the pool checks the
writer only after a connection has been idle for at least one second.
SQLx 0.9.1 pings connections when returning them to the pool.
Repeated busy checkouts can skip the writer check indefinitely. A read can reach
the former writer, and a write can fail during promotion. The store closes
the connection on PostgreSQL `25006` or MariaDB `1290` or `1792` and returns
the error to the caller. Route connections to a fenced writer and close
old sessions on promotion. The helper pools use a 10-minute maximum lifetime
and 2-minute idle timeout. Custom pools must configure equivalent checks.

Budget one pooled connection per PostgreSQL listener. Use a direct
connection or session pooling for `LISTEN`. PgBouncer transaction pooling
does not preserve listener sessions. If application queries use transaction
pooling, create a separate `PostgresStore` with a direct or session pool
for the listener. Queue-wide notifications wake every listener for that
queue. For static assignments, configure producers with
`with_partition_notifications()` and consumers with
`scheduler.with_wakeup(listener_store.partition_wakeup(&route))`.
This selects a channel per partition across revisions. The two notification
modes use separate channels. Keep polling enabled during a changeover and
for future jobs. Long queue names with the same prefix can share a channel
and cause extra polls.

Keep the heartbeat interval plus a slow store call well below the lease duration.
A timeout applies separately to each attempt. Database calls made directly
by the host need application deadlines.

On polling errors the scheduler doubles the upper delay bound up to the cap
and chooses a delay from the upper half of that range. Successful polls reset
the bound. Final writes retry with the same lease token and continue renewing
the lease even while awaiting batch replies. A final result has at most eight
attempts and 30 seconds by default. The default shutdown limit is the execution timeout
plus two store timeouts, cancellation grace and the write timeout. This gives
340.1 seconds with the defaults. Set the pod termination grace above this
budget or configure an explicit shorter drain. Configure both with `with_persistence_limits(write, drain)`. A permanent
rejection, exhausted write budget or writer panic stops admission. At the drain
deadline, the scheduler aborts local tasks and returns an error. Unconfirmed
work can be reclaimed when leases expire. Use the logged operation, code and
attempt to investigate failures. For example, check queue declarations after
a PostgreSQL 23503 or MariaDB 1452 error. A completion with an
unknown outcome can return `LeaseLost` after a successful commit. Check history
before taking action.

To shut down, cancel the replica's token and await `run`. The scheduler drains
work already acquired, including a batch in progress. Allow time for handler
timeouts, cancellation grace (`with_cancellation_grace`, 100 ms default) and final
writes. Routine `LeaseLost` outcomes are logged and metered via
`schedlock_lease_losses_total`; `run` returns the first non-lease-loss worker or
persistence error after draining. Monitor metrics during execution. A store outage
triggers backoff. Invalid queue configuration stops the scheduler after
draining. Blocking code or detached child tasks require host-level controls.

## Manage jobs

Call `store.administer(id, command).await?` on an `AdminStore`. Invalid
transitions return an error. Commands and claims use the same row lock.
A successful command and its history event commit together.

| Command | Accepted from | Result |
| --- | --- | --- |
| `Pause` | Active Pending or Failed | Exclude future claims, preserving time and retries |
| `Resume` | Paused | Restore eligibility. Pending jobs still use their misfire policy |
| `Reschedule(schedule)` | Pending or Failed | Replace the schedule, reset retries and retain pause status |
| `Cancel` | Pending, Failed or Running | Mark Completed with Cancelled control and invalidate the lease |
| `Replay` | Decodable DeadLetter | Retry the original occurrence immediately with a new retry budget |
| `Discard` | DeadLetter, including quarantined rows | Mark Completed with Cancelled control and retain the evidence |

Running jobs cannot be paused or rescheduled. A cancelled worker observes the
lost token on its next heartbeat or final write. Cancellation cannot retract
an external request. A cancelled trigger cannot resume. Create a new ID if
the work must run again.

Use `list(state, after_id, limit)` for summaries including control status and
`dead_letters(after_id, limit)` for the failure queue. Start with `None`.
For the next page, pass the last returned UUID. Use `history(id, 0, limit)`
for the first history page and the last sequence as the next exclusive cursor.
Both APIs return up to 1,000 records per call. Sequence numbers can have gaps.
Use `get(id)` for the definition and most recent diagnostic. A corrupt definition
may prevent decoding. List and history remain available independently.

**Before replay**, check the external system using the occurrence key. Fix the
handler or dependency first. Replay preserves the current occurrence and its
stored successor. For a recurring dead letter created before migration 0002,
the scheduler reconstructs a missing successor at replay. CatchUpAll uses
the next original tick. Other policies resume after the replay time. For quarantined data, reconstruct a validated replacement and
discard the damaged row. Never bulk replay without checking downstream effects.

## Retention

Schedule `purge_completed_before(cutoff)` on a maintenance connection with
DELETE access to `schedlock_triggers`. Each call deletes up to 1,000 rows
completed strictly before the UTC cutoff. Repeat in bounded maintenance
windows. Keep enough capacity to remove rows as fast as they accumulate.
PostgreSQL skips locked candidates. Check again after concurrent work settles.

The retention index uses completion time. The separate claim index restricts
polling to due rows in one partition. Completed rows have no due time. Retain
the registration key and its row to prevent a restarted pod from recreating
a finished schedule. Use independent inserts for high-volume one-shot work.
Never reuse purged IDs. Purging preserves history and unresolved dead letters.
Review dead letters before replay or discard. Discard makes an unregistered
row eligible for normal retention.

History excludes heartbeat renewals, payloads and handler error text. For
high-throughput clusters where per-attempt history is unnecessary or too costly,
call `.with_history(false)` on `PostgresStore`, `MariaDbStore`, or `MemoryStore`
to skip writing `schedlock_history` rows on claim, completion, retry, and
administration while preserving completed-row retention timestamps. When
retaining history at high volume, consider time-partitioning `schedlock_history`
by `recorded_at` only after redesigning the key. PostgreSQL requires the
partition column in the primary key. The current `seq` key prevents direct
conversion. Preserve sequence cursor semantics and test restore and rollback
before moving data. The shipped schema uses bounded deletes.
Run `prune_history(cutoff)` with an approved UTC retention cutoff. Each call
deletes up to 1,000 older events. Repeat until the returned count is zero.
Alternatively, spawn `run_retention(store, RetentionConfig::default(), stop)`
in a service task to execute bounded `purge_completed_before` and
`prune_history` sweeps periodically on a jittered interval.
The default runner sleeps 15–30 seconds between sweeps. It uses store time,
retains unregistered completions for seven days and history for 30 days, and
deletes up to 100 batches of 1,000 rows per table. Both SQL stores skip locked
rows. A short batch can leave locked rows for the next sweep. At 1,000 one-shot
jobs/s with two events each, keep the full cycle below 50 seconds to avoid
history growth after the retention window. Measure sweep duration, disk use
and replication lag. Disable history only when the audit policy permits it.

History is operational data. Keep any required immutable audit trail separately.

## Observe and respond

Clone `scheduler.metrics()` before calling `run`. Serve `metrics.prometheus()`
with `Content-Type: text/plain; version=0.0.4` from an authenticated monitoring
route. When running multiple schedulers in one pod, register each `Metrics`
handle in a `MetricsRegistry` and serve `registry.prometheus()`, which emits one
`# TYPE` header per family with `queue` and `partition` labels. Counters reset
on restart. The registry aggregates workers on the same route and ignores
duplicate handle registrations. Dynamic schedulers use `partition="dynamic"`
and report `schedlock_owned_partitions`. Collect `queue_stats(&route)` on a
separate schedule for every partition, including unowned partitions. It counts
all revisions with separate due, expired-lease and dead-letter queries in one
statement. Exact counts still scale with backlog. Cache results for scrapes and
append `stats.prometheus()` once per partition. Alert on rising
`schedlock_oldest_due_seconds`, `schedlock_due_jobs`, `schedlock_expired_leases`
and `schedlock_dead_letters`. `schedlock_execution_seconds` measures attempt time including final
writes; `schedlock_start_lag_seconds` measures `scheduled_at`-to-start delay.
Failures are broken down into `schedlock_transient_failures_total`,
`schedlock_permanent_failures_total`, `schedlock_timeouts_total`,
`schedlock_panics_total`, `schedlock_missing_handlers_total`, and lease/store
errors. `schedlock_retries_total` counts attempts with `retries > 0`.
Use `schedlock_poll_errors_total`, `schedlock_renew_errors_total` and
`schedlock_write_errors_total` to distinguish failed operations. Divide
`rate(schedlock_poll_microseconds_total[5m])` by `rate(schedlock_polls_total[5m])`
for mean claim latency in microseconds (or use `schedlock_poll_seconds_total`).

| Signal | First response |
| --- | --- |
| `increase(schedlock_store_errors_total[5m]) > 0` | Check writer reachability, pool saturation, migrations and lock waits |
| `increase(schedlock_lease_losses_total[5m]) > 0` | Check cancellations, worker stalls, database time and promotion events |
| `increase(schedlock_timeouts_total[5m]) > 0` | Inspect downstream latency before raising deadlines |
| Rising `schedlock_failures_total` | Check recent history and the dead-letter queue |
| `schedlock_active` stays at capacity | Compare due backlog with `rate(schedlock_successes_total[5m])` |
| Increasing `schedlock_execution_seconds_bucket` latency | Compare handler latency with commit and pool latency |

Use a read-only database account to check the oldest waiting job and dead-letter
count. Compare `oldest` with the database clock in UTC.

```sql
SELECT state, COUNT(*) AS jobs, MIN(available_at) AS oldest
FROM schedlock_triggers
WHERE control = 'Active' AND state IN ('Pending', 'Failed', 'DeadLetter')
GROUP BY state;
```

Enable the facade's `opentelemetry` feature and install an OpenTelemetry 0.33
global tracer provider in the application before starting a scheduler.
Configure the exporter there. Call `Trigger::with_current_trace()` while the
producer span is active to persist W3C traceparent and tracestate. The built-in
stores preserve them across claims and outbox forwarding. Baggage is excluded.
Use this only for trusted producers. Custom stores can implement
`claim_with_context` to return persisted context with each claim. The scheduler emits `schedlock.execute` spans
with `schedlock.job.id`, `schedlock.handler`, `schedlock.queue`,
`schedlock.partition`, `schedlock.retries`, `schedlock.scheduled_at`,
`schedlock.start_lag_ms`, `schedlock.timeout`, `schedlock.outcome`, and result
status, and propagates the context to handler futures. Flush and shut down the
provider after draining workers.
The library does not install a global subscriber or send telemetry by itself.

## Database failover

A database controller owns replication, fencing and promotion. MariaDB
replication must use `binlog_format=ROW` because `SKIP LOCKED` and bounded
`DELETE ... LIMIT` statements are unsafe under statement-based replication.
SQLx reconnects through the configured writer endpoint when failed connections
are replaced. Use an endpoint that closes old connections on promotion. If the
connection URL changes, drain and recreate the pool and scheduler with the new
URL.

1. Stop writes to the former primary and confirm it cannot accept traffic.
2. Check replication position and record any possible loss of recent commits.
3. Promote the chosen replica through the database controller. Route the
   writer endpoint to it and close connections to the old primary.
4. Verify that polling resumes and expired leases are reclaimed. Compare recent
   execution history with downstream effects before replaying any uncertain work.
5. Restore redundancy and confirm the old primary cannot rejoin as a writer.

Async replication can lose acknowledged changes. Neither a lease token nor a
successful failover drill guarantees exactly-once external effects.

## Verify a deployment

Run these checks in an isolated environment with Docker. The failover scripts
create disposable database pairs and kill their own primary containers.
They never use the application's connection URL.

```sh
cargo test --locked --workspace --all-features
cargo run --locked -p schedlock --example operations
cargo bench --locked -p schedlock-core --bench throughput
DB_BACKEND=postgres cargo test --release --locked -p schedlock --all-features --test capacity -- --ignored --nocapture
DB_BACKEND=mariadb cargo test --release --locked -p schedlock --all-features --test capacity -- --ignored --nocapture
LOAD_SECONDS=300 bash scripts/cluster.sh postgres
LOAD_SECONDS=300 bash scripts/cluster.sh mariadb
bash scripts/failover.sh postgres
bash scripts/failover.sh mariadb
```

The microbenchmark measures in-memory claims and completions in batches of
32, excluding setup. The load test uses four schedulers and waves of 64 jobs.
It reports throughput and submission-to-handler latency at p50, p95 and p99.
Every wave checks distinct job IDs and persisted completion. The **Database tests**
workflow checks each version without the load phase. The **Benchmarks** workflow
sets `LOAD_SECONDS=30` to run only the load test for each version. Compare repeated runs on deployment
hardware using the same workload and retain the output. These measurements
do not predict capacity for production handlers.

The failover drill replicates 256 waiting jobs and a running claim to the standby.
It stops the primary
and disconnects the writer for longer than a lease. It then promotes the
standby and routes the same endpoint to it. The test checks that one worker
loses ownership, the replacement receives the original occurrence and one
completion reaches durable history.

## Measure throughput and recovery

Pushing a `v*` tag starts [Benchmarks](../.github/workflows/benchmarks.yml)
and [Release](../.github/workflows/release.yml) independently. A benchmark
failure marks the benchmark run as failed and leaves publishing unaffected.
A manual release dry run does not start benchmarks.

To repeat a measurement, open **Actions → Benchmarks → Run workflow**.
Choose the revision, suite and database backend. The `core` suite uses only
memory. The `load` suite tests every supported version of the selected backend.
The `capacity`, `sustained` and `kubernetes` suites run separately on PostgreSQL
16 or MariaDB 11.4. Use `all` for both selectors to repeat the release measurements.
Compare the job summaries and download the artifacts named with the commit SHA.
The SQL artifacts include the runner capacity and Rust version.

Include index maintenance in the write budget. At migration 0008,
PostgreSQL has ten indexes on `schedlock_triggers`, including the primary
key and unique registration index. State changes update indexed columns
and prevent heap-only tuple (HOT) updates. Partial indexes apply only to
matching rows. Measure WAL volume, dead tuples and autovacuum activity over
a full claim, completion and retention cycle. InnoDB secondary indexes
carry the trigger's `VARCHAR(36)` primary key. Track index size and redo
volume as well as job throughput. Disabling history saves event writes
but leaves trigger index maintenance unchanged.

The capacity test uses PostgreSQL 16 or MariaDB 11.4 in an isolated container.
It starts four worker processes on the same runner, each with a 16-connection
pool shared by the store and its handler, 32 execution slots, 5 ms polling,
a six-second lease and one-second heartbeats. A separate 16-connection producer
submits 1 KiB one-shots through the public insert API. Each handler writes a
durable effect with a unique occurrence key in the same database.

The crash drill kills an additional worker after its effect commits but before
completion. It requires two deliveries, one effect and one recorded success.
The capacity phases then offer 1,000 jobs/s for 60 seconds and 10,000 jobs/s
for five seconds. The baseline drains before the burst. Due times follow a fixed
schedule even if the producer reaches its limit of 128 outstanding inserts.
Each phase checks the submitted IDs, scheduled times, delivery counts, worker
participation and final states. The cutoff count is sampled from the database.
The summary reports the observation delay, acknowledgements received by the
deadline, elapsed drain time and due-to-handler p50, p95 and p99.

A green process capacity test verifies correctness within the timeout.
Check the PostgreSQL and MariaDB job summaries for throughput. If submissions
fall behind, inspect pool wait times and insert latency. If acknowledgements
keep up but completions lag, inspect the oldest due time, database locks,
transaction times and handler latency. A persistent gap means the queue is
growing. Verify the target on deployment hardware with realistic payloads,
network latency, replication and downstream work. Test again with one worker
unavailable. Define an acceptable p99 delay and burst recovery time before
using these measurements to size a deployment.

## Sustained throughput test

Use a dedicated Docker runner to measure capacity. Run each backend separately.
For a manual run on GitHub, select `sustained` in **Benchmarks**. Choose
`postgres`, `mariadb` or `all`. The same throughput threshold applies to
manual and release measurements.

```sh
SCHEDLOCK_10K=1 DB_BACKEND=postgres cargo test --release --locked -p schedlock --all-features --test capacity -- --ignored --nocapture
SCHEDLOCK_10K=1 DB_BACKEND=mariadb cargo test --release --locked -p schedlock --all-features --test capacity -- --ignored --nocapture
```

The [test](../crates/schedlock/tests/capacity.rs) offers 12,000 jobs/s for
60 seconds. It requires at least 10,000 completions/s at the cutoff and
over the full run including drain. The cutoff calculation includes the
time to observe the count. The test verifies all 720,000 occurrence keys,
their scheduled times, completed states and single deliveries. A separate
crash drill checks recovery after a committed effect. History stays enabled.

### Diagnose a missed throughput target

The sustained GitHub job publishes a summary and a `diagnostics/` directory
in its artifact, including when the throughput assertion fails. The summary
excludes the crash drill and covers the load and drain phases. Use
`phase.txt` for the start time in Unix microseconds, job count and load duration.

- `queue.csv` shows jobs and batches per second, mean transaction times,
  outstanding jobs, unclaimed jobs and jobs in flight. These estimates use
  client acknowledgements. They can differ slightly from a database snapshot.
- `batches-*.csv` records each successful nonempty submission, claim, handler
  effect and completion batch. Latency includes connection acquisition, query
  execution, retries and commit. Use the p95 and p99 values in `summary.md`
  to find slow operations.
- `host.csv` reports CPU use, I/O wait, CPU steal time, disk throughput and
  mean read and write latency per interval across Linux block devices. These
  counters include all processes on the runner. `host.txt` has the raw samples.
- `database.csv` samples lock waiters, deadlocks and WAL or redo bytes each
  second. PostgreSQL also reports I/O waiters. MariaDB reports cumulative
  row lock waits and wait time in milliseconds. Blank fields are unavailable.
  Sampling can miss brief waits.

Compare the first 60 seconds with the drain period. If the queue grows,
check which batch latencies rise alongside CPU use, disk latency or lock
waits. High throughput alone does not establish disk saturation.

To collect the same diagnostics on Linux, use a fresh absolute directory
per run. For example, run this from the repository root with Docker available.

```sh
export SCHEDLOCK_DIAGNOSTICS="$(mktemp -d)"
SCHEDLOCK_10K=1 DB_BACKEND=mariadb cargo test --release --locked -p schedlock --all-features --test capacity -- --ignored --nocapture
python3 scripts/capacity_report.py "$SCHEDLOCK_DIAGNOSTICS"
```

### Profile database work in isolation

Select `profile` in the GitHub **Benchmarks** workflow to run the database
profiles without the sustained load. The `sustained` jobs also run them in
fresh containers after the load test, even if the throughput check fails.
Each job publishes `profile.csv` and the test log with its artifacts.

The PostgreSQL comparison uses two fresh databases with the same indexes.
The previous layout uses the default fillfactor. The current layout uses 50.
Each processes 8,192 one-shot jobs in batches of 128. Each job has a 1 KiB
payload and two history events. The test measures the change in the
cluster's WAL insert position from the first insert through the final
completion. It also reports trigger table and index sizes. Compare bytes
per job across the two layouts. Background writes can affect the totals.

The MariaDB profile uses a single database session for each batch size.
After warm-up, it profiles ten claims of 32 jobs and ten claims of 128 jobs.
It reports mean server CPU time (user plus system) and elapsed time in
microseconds for selection, lease updates, history inserts and commit.
These measurements exclude the Rust client and the rest of the workload.
Compare them with the sustained run's end-to-end claim latency. The
profiler itself adds overhead, and server activity can affect CPU samples.

### Reproduce the load

To reproduce the workload, use these settings.

- Send batches of 120 one-shot jobs with 1 KiB payloads using `insert_batch`.
  Rotate across four static partitions with up to eight outstanding batches.
- Run four processes with one partition each, 256 execution slots, a
  16-connection pool per process and `with_completion_batching()`. The
  producer has a separate 16-connection pool. A production deployment
  needs replacement workers for failed partitions.
- Use a bounded [ledger writer](../crates/schedlock/tests/capacity/ledger.rs)
  per process. Each handler waits for its effect to commit. Each statement
  can insert up to 128 effects. The ledger detects duplicate deliveries.
- PostgreSQL uses 512 MiB shared buffers, a 4 GiB WAL size target and a
  15-minute checkpoint timeout. MariaDB uses a 1 GiB buffer pool and a
  1 GiB redo log. The test keeps durable commits enabled.

The test applies the optional throughput profile after migration 0008.
For your own database, review the scripts below and apply the selected
profile separately during provisioning. On a populated database, plan
for DDL locks and disk use. The profile does not change SQLx migration
history. Check index requirements before each subsequent upgrade.

| Backend | Optional profile | Trade-off | Restore default indexes |
| --- | --- | --- | --- |
| PostgreSQL | [Apply](../crates/schedlock-postgres/profiles/throughput.sql) | Slower queue and handler pagination, more space for pending rows | [Restore](../crates/schedlock-postgres/profiles/restore.sql) |
| MariaDB | [Apply](../crates/schedlock-mariadb/profiles/throughput.sql) | Slower queue, handler, state and dead-letter queries | [Restore](../crates/schedlock-mariadb/profiles/restore.sql) |

The PostgreSQL profile sets the trigger table's `fillfactor` to 50. New
inserts leave room for the claim and completion updates on the same page.
This can reduce WAL when the job definition stays unchanged. A queue with
many future jobs can use more pages before workers claim them. Changing
the setting does not repack existing rows. The restore script resets the
fillfactor to the table default. Record and reapply any custom setting.

These settings target short, batchable jobs. Test actual handlers and
replication latency before sizing a deployment. At 10,000 one-shots/s
with two history events each, retention must eventually remove 30,000
rows/s. Run a longer test that includes retention, backups and failover.

## Kubernetes capacity gate

The weekly [Recovery drills](../.github/workflows/recovery.yml) workflow runs
the primary failover and Kubernetes recovery checks for each backend. It passes
`--recovery-only` to `scripts/multipod.sh` to stop after the pod recovers.
The `kubernetes` benchmark runs the full sequence including the load phases.

The Kubernetes matrix uses a disposable single-node kind cluster for each
database. Each cluster runs a database, a driver and three active workers.
Each worker runs a default scheduler and a second scheduler for a limited queue.
The test checks registration, ownership, a two-lease limit and revision gating,
then rolls the worker deployment from revision 1 to 2. Both revisions use the
same binary with different declared capabilities. The test checks SIGTERM drain
records, completed work, effects and history. It then deletes the pod holding
a deliberately blocked handler after its effect commits. The next delivery
must reuse the same effect key and record one success. The test then scales
the restored deployment to two workers.

The driver first measures start delay at 500 jobs/s for 30 seconds. It then
offers 1,200 jobs/s for 60 seconds. Each phase submits batches every 50 ms. Each job has
a 1 KiB payload and writes a durable effect. The benchmark checks all 87,000 occurrence
keys, attempts, completion states and participation by both remaining workers.
In the higher-load phase, both the rate at cutoff and the rate including drain must
reach 500/s. The job summary reports p99 start delay and whether both rates
reach 1,000/s. Use a fresh kind cluster with Docker, kubectl, jq and Rust
to repeat the test. Supply the name of that disposable cluster as the second
argument to `bash scripts/multipod.sh postgres CLUSTER` or substitute `mariadb`.

A single-node test cannot establish availability across nodes or zones.
Repeat it on deployment hardware with real handlers, network latency, database
replication and your own p99, failure recovery and backlog limits.
