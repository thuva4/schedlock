# Operating schedlock 0.1

## Deploy and upgrade

Use one writable database endpoint for every replica. Register the same named
handlers everywhere. Decide how the application will deduplicate each effect.
Keep the same UUID and scheduled instant across retries and recovery.

1. Back up the scheduler tables and the SQLx migration history. Verify that the
   backup can be restored to an isolated database.
2. Stop all earlier replicas and allow their handlers to drain. Old claim queries
   do not check pause status. Do not run mixed versions during this upgrade.
3. Apply the schema with a migration account. For a dedicated SQLx migration
   history, run `store.migrate().await?`. For an existing application migration
   system, apply the database-specific SQL files in order. Use one method only.
4. For an existing 0001 schema, apply only `0002_operations.sql`. It adds
   `control` with default `Active`, a history table and indexes. It does not
   rewrite job definitions. Existing triggers have no retrospective history.
   Check the database lock budget before running DDL on a large table.
5. Confirm that all existing IDs, states, payloads and due times remain intact.
   Run a canary one-shot and verify a Claimed event followed by Succeeded.
6. Start the remaining replicas. Use a runtime role with SELECT, INSERT and
   UPDATE on the trigger table, plus SELECT and INSERT on the history table.
   Grant PostgreSQL sequence USAGE for history inserts. Give retention jobs
   DELETE on history separately. Restrict administration in the application.

SQLx checks migration checksums. Never edit applied migrations. MariaDB can
commit DDL independently. After a partial migration, stop workers and compare
the actual schema with both migration files before restoring or completing the
upgrade. Do not clear a dirty migration marker without verifying the schema.

**Rollback.** Stop new replicas first. Export the control and history records.
An older worker can execute paused work. Restore the pre-upgrade backup into
an isolated database, reconcile work completed since backup and verify pending
jobs before redirecting traffic. Preserve the original database for investigation.
Never assume that restoring scheduler state rolls back external effects.

## Set operating limits

| Setting | Default | Operational effect |
| --- | --- | --- |
| `Config::concurrency` | 8 | Maximum workers per scheduler |
| `Config::poll_interval` | 250 ms | Normal interval between claim batches |
| `Config::lease_duration` | 30 s | A stale owner loses the right to write at expiry |
| `Config::heartbeat_interval` | 10 s | Renew while a handler runs |
| `Resilience::execution_timeout` | 300 s | Drop an overdue cooperative future and apply its retry policy |
| `Resilience::store_timeout` | 5 s | Bound each scheduler store call, including pool wait |
| `Resilience::max_poll_backoff` | 30 s | Maximum failed-poll delay, at least the normal poll interval |

Size the pool for peak claims, renewals and completions across all replicas.
Leave room for administrative and database maintenance connections. Keep the
heartbeat interval plus a slow store call well below the lease duration.
A timeout applies separately to each attempt. Database calls made directly
by the host need application deadlines.

On polling errors the scheduler doubles the upper delay bound up to the cap
and chooses a delay from the upper half of that range. Successful polls reset
the bound. Final writes retry with the same lease token until the local lease
deadline. A completion with an unknown outcome can return `LeaseLost` after a
successful commit. Check history before taking action.

To shut down, cancel the replica's token and await `run`. The scheduler drains
work already acquired, including a batch in progress. Allow time for handler
timeouts and final writes. The first worker error is returned after draining.
Monitor metrics during execution. Repeated poll failures do not terminate the
scheduler. Blocking code or detached child tasks require host-level controls.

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

History excludes heartbeat renewals, payloads and handler error text. Run
`prune_history(cutoff)` with an approved UTC retention cutoff. Each call
deletes up to 1,000 older events. Repeat until the returned count is zero.
History is operational data. Keep any required immutable audit trail separately.

## Observe and respond

Clone `scheduler.metrics()` before calling `run`. Serve `metrics.prometheus()`
with `Content-Type: text/plain; version=0.0.4` from an authenticated monitoring
route. Use a distinct scrape target per scheduler. Counters reset on restart.
The histogram measures attempt time including final writes. Failures include
timeouts and lease losses. Do not add those counters to the failure total.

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

Enable the facade's `opentelemetry` feature and install an OpenTelemetry 0.31
global tracer provider in the application before starting a scheduler.
Configure the exporter there. The scheduler emits `schedlock.execute` spans
with result status and `schedlock.timeout`, and propagates the context to
handler futures. Flush and shut down the provider after draining workers.
The library does not install a global subscriber or send telemetry by itself.

## Database failover

A database controller owns replication, fencing and promotion. SQLx reconnects
through the configured writer endpoint when failed connections are replaced.
Use an endpoint that closes old connections on promotion. If the connection
URL changes, drain and recreate the pool and scheduler with the new URL.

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
cargo test --locked -p schedlock-core --all-features --test contract --test resilience --test otel
cargo run --locked -p schedlock --example operations
cargo bench --locked -p schedlock-core --bench throughput
DB_BACKEND=postgres cargo test --release --locked -p schedlock --all-features --test capacity -- --ignored --nocapture
DB_BACKEND=mariadb cargo test --release --locked -p schedlock --all-features --test capacity -- --ignored --nocapture
LOAD_SECONDS=300 cargo test --locked -p schedlock-postgres --test cluster -- --ignored --nocapture
LOAD_SECONDS=300 cargo test --locked -p schedlock-mariadb --test cluster -- --ignored --nocapture
bash scripts/failover.sh postgres
bash scripts/failover.sh mariadb
```

The microbenchmark measures in-memory claims and completions in batches of
32, excluding setup. The load test uses four schedulers and waves of 64 jobs.
It reports throughput and submission-to-handler latency at p50, p95 and p99.
Every wave checks distinct job IDs and persisted completion. CI runs 30 seconds
per database version. Compare repeated runs on deployment hardware using the
same workload and retain the output. These measurements do not predict
capacity for production handlers.

The failover drill replicates 256 waiting jobs and a running claim to the standby.
It stops the primary
and disconnects the writer for longer than a lease. It then promotes the
standby and routes the same endpoint to it. The test checks that one worker
loses ownership, the replacement receives the original occurrence and one
completion reaches durable history.

## Measure throughput and recovery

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

A green result means the workload completed correctly within the test timeout.
Check the capacity job summaries separately for throughput. If submissions
fall behind, inspect pool wait times and insert latency. If acknowledgements
keep up but completions lag, inspect the oldest due time, database locks,
transaction times and handler latency. A persistent gap means the queue is
growing. Verify the target on deployment hardware with realistic payloads,
network latency, replication and downstream work. Test again with one worker
unavailable. Define an acceptable p99 delay and burst recovery time before
using these measurements to size a deployment.
