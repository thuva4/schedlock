# Contributing to SchedLock

## Before you open a pull request

Use stable Rust with `rustfmt`, Clippy and Python 3. Run `make check` from the
repository root. This runs formatting, lint, documentation, workspace tests,
examples and the capacity report tests without Docker. It also runs the README
Quickstart as a separate application so the workspace's dev-dependencies cannot
hide a missing dependency.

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

Each case uses a disposable database. The migration tests check that each
store exports its initial migration as `SCHEMA` and that running `migrate()`
twice preserves jobs. Keep published migrations unchanged. When adding a
migration, update the schema export and test upgrades from the published schema.

## Nightly tests

The nightly workflow uses a fresh random seed for each run. To reproduce a
failure, check out the failing commit and use the seed from the run summary.

```sh
PROPTEST_RNG_SEED=4244822257838727811 PROPTEST_CASES=10000 cargo test --locked -p schedlock-core --all-features --test properties
```

The stress test runs 20 rounds per store. In each round, ten schedulers
compete for 100 jobs. The test checks for missing and duplicate executions.
It then races cancellation, completion and lease renewal ten times.
Use `core` for the in-memory store or replace it with `postgres` or `mariadb`
to run with Docker.

```sh
cargo test --locked -p schedlock-core --all-features --tests -- --ignored --nocapture concurrency_stress
```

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
