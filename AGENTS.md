# Agent instructions

Run database tests only in CI. Never start or run a database locally, including
through Docker, Testcontainers, bundled binaries, or a temporary instance.
Do not connect to a local database for checks, migrations, or benchmarks.

Use `make check` for local checks. It uses the in-memory store and skips the
database integration tests. Use the GitHub Actions integration workflow for
PostgreSQL and MariaDB tests.
