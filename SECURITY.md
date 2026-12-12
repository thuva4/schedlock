# Security review for 0.1.0

Reviewed on 2026-12-11. The review covers the Rust workspace, SQL migrations,
runtime failure handling and CI. This is a source and dependency review.
It does not certify the deployment, its access controls or its handlers.

## Findings and controls

* Workers can run registered Rust handlers. Treat trigger creation and database
  writes as privileged operations. Validate each payload against the handler's
  schema and set a size limit before insertion. The library has no tenant or
  identity boundary. Give operators separate authorisation for replay, cancel,
  reschedule, discard and history deletion. Log the actor in the calling service.
* SQL queries bind input values. Workers lock rows before validating the token
  and database clock. Tests reject stale renewals, failures and completions.
  A token only fences scheduler writes. An external effect needs its own
  idempotency check. Keep the database on a private network and require
  verified TLS. Restrict migration credentials to the deployment step.
* Job payloads and the last handler error persist in the database. Return safe
  diagnostic codes from handlers. Never return passwords, tokens or raw customer
  data. Event history excludes payloads, error text and lease tokens. Prometheus
  output has no user-controlled labels. Treat tracing output as internal because
  spans include trigger IDs and handler names. Configure panic hooks in the host.
* Protect the metrics endpoint in the application. The library opens no listener.
  Restrict database backups and history access and document retention periods.
* The worker isolates malformed definitions in DeadLetter. The administrative
  list reads metadata without decoding payloads. A caller can inspect the
  quarantine event and discard the row. Do not replay untrusted definitions.
* Heartbeat loss, worker cancellation and execution timeouts drop cooperative
  futures. Blocking code, spawned child tasks and irreversible effects can outlive
  them. Run untrusted or non-cooperative jobs in isolated processes.

## Dependency review

The 2026-12-12 scan of the workspace lockfile found no known vulnerabilities.
SQLx 0.9.1 removes the dependency on `rsa` and allows the lockfile to use
`libsqlite3-sys` 0.40.0. CI fails on any vulnerability that `cargo audit` reports.

The audit flags chrono 0.4.46 and test-only astral-tokio-tar 0.6.4 as
unmaintained. Track their replacements during dependency updates. Changing the
SQLx major dependency requires compatibility testing because the pool types
are public. A downstream application must audit its own resolved dependency
tree.

Report suspected issues privately to the repository owner. Include the affected
revision and conditions. Remove secrets and private payloads from evidence.
