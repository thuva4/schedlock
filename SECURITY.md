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

Run `cargo audit` for the unfiltered report. The initial scan reported six
vulnerabilities. Updating Testcontainers to 0.28 moved the test-only archive
dependency to 0.6.4, clearing four advisory IDs. Two findings remain in the
lockfile. The CI review keeps them visible and checks these exact conditions.

| Finding | Scope and decision |
| --- | --- |
| [RUSTSEC-2026-0459](https://rustsec.org/advisories/RUSTSEC-2026-0459.html) | SQLx resolves libsqlite3-sys 0.30.1 in the lockfile. The all-target workspace tree has no compiled SQLite consumer. Reassess before enabling any SQLite feature. |
| [RUSTSEC-2023-0071](https://rustsec.org/advisories/RUSTSEC-2023-0071.html) | Only sqlx-mysql 0.8.6 brings in rsa 0.9.10. Its connection/auth.rs uses public-key encryption. The advisory concerns private-key operations. No scheduler code uses RSA private keys. Reassess any additional consumer or driver change. |

The audit also flags chrono 0.4.46 and test-only astral-tokio-tar 0.6.4 as
unmaintained. Track their replacements during dependency updates. Changing the
SQLx major dependency requires compatibility testing because the pool types
are public. A downstream application must audit its own resolved dependency
tree. A successful CI review still includes the two findings above.

Report suspected issues privately to the repository owner. Include the affected
revision and conditions. Remove secrets and private payloads from evidence.
