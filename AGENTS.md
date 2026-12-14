# Agent instructions

## Database tests

Run database tests only in CI. Never start or run a database locally, including
through Docker, Testcontainers, bundled binaries, or a temporary instance.
Do not connect to a local database for checks, migrations, or benchmarks.

Use `make check` for local checks. It uses the in-memory store and skips the
database integration tests. Use the GitHub Actions integration workflow for
PostgreSQL and MariaDB tests.

## Throughput before merging

Before every merge into `main` or `master`, check whether the change reduces
throughput relative to the current target branch.

- Compare the target and candidate commits in CI. Use the same workload,
  database version, runner capacity, worker count, and configuration. For a
  change to a default, also compare the old and new defaults.
- Check each affected workload separately, including steady traffic, bursts,
  and sustained load. Compare completed jobs per second at the cutoff and
  including drain time. A gain in one workload cannot offset a loss in another.
- Record both commit IDs, the CI links, measured rates, and percentage changes.
  Repeat noisy or inconclusive measurements before deciding. A passing test or
  an absolute throughput target alone does not establish that throughput held.
- If throughput drops, stop the merge. Fix the regression and repeat the
  comparison. If the comparison is missing or inconclusive, do not merge.

Only security and reliability bug fixes can justify a throughput regression.
Even then, first find and benchmark alternatives that preserve throughput.
If a loss is unavoidable, document the risk of delaying the fix, the measured
loss, the alternatives tried, and how to recover the lost throughput.
