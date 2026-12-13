# Contributing to SchedLock

## Before you open a pull request

Use stable Rust with `rustfmt` and Clippy. Run `make check` from the repository
root. This runs the same formatting, lint, documentation, workspace tests and
examples as the CI workflow. It does not require Docker.

- Add a test for each new behaviour. For each bug fix, include a regression
  test that fails before the fix and passes afterwards.
- Describe the behaviour and the checks you ran in the pull request. Identify
  checks you could not run. Update the public documentation if behaviour changes.
- For a dependency or toolchain change, also run
  `cargo +1.94.0 test --workspace --all-features --locked`. The workspace
  `rust-version` in [Cargo.toml](Cargo.toml) defines the minimum Rust version.

## Where to put tests

| Behaviour | Location |
| --- | --- |
| Schedule rules, retry policy and generated invariants | [Core tests](crates/schedlock-core/tests) |
| Timeouts, cancellation and injected storage failures | [Resilience tests](crates/schedlock-core/tests/resilience) |
| Behaviour shared by all stores | [Conformance modules](crates/schedlock-core/src/conformance) |
| Database locks, migrations and transactions | [PostgreSQL tests](crates/schedlock-postgres/tests) and [MariaDB tests](crates/schedlock-mariadb/tests) |

Use a controlled store clock for timestamps and paused Tokio time for timers
where possible. For a store contract, run the same assertions against
`MemoryStore` and both SQL stores. Register the case in each backend's
`cluster` test target. Cargo discovers new test targets automatically.

Run the SQL tests with Docker for storage or migration changes.

```sh
bash scripts/cluster.sh postgres
bash scripts/cluster.sh mariadb
```

Each case uses a disposable database. The migration tests apply each earlier
migration prefix, seed records and upgrade to the current schema twice.
Add a fixture for any new data transformation. Keep published migrations
unchanged and append the next migration to both stores' `SCHEMA` constants.

## Coverage and mutation tests

Install `llvm-tools-preview` with rustup and `cargo-llvm-cov` with Cargo.
Run `bash scripts/coverage.sh core` to produce a summary and LCOV file under
`target/coverage/core/`. Core production code must reach 85% line coverage.
Use `postgres` or `mariadb` to collect separate SQL reports with Docker.
The SQL reports have no minimum threshold.

The weekly mutation workflow uses `cargo-mutants` to change scheduling and
lease logic and run the tests. Inspect the `missed.txt` artifact for changes
that no test detected. To investigate a single function locally, install
`cargo-mutants` and run, for example,

```sh
cargo mutants -p schedlock-core --all-features --re 'Trigger::validate_stored' -- --locked
```

See the [operations guide](docs/OPERATIONS.md#measure-throughput-and-recovery)
for the separate release benchmarks and recovery drills.
