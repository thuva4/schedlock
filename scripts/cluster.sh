#!/usr/bin/env bash
# The release benchmarks set LOAD_SECONDS to include the sustained load phase.
set -euo pipefail
backend=${1:?expected postgres or mariadb}
case "$backend" in
    postgres) versions=(14 16) ;;
    mariadb) versions=(10.6 11.4) ;;
    *) echo "Unknown backend: $backend" >&2; exit 2 ;;
esac

# Each test owns its container. Keep the benchmark isolated from other tests.
args=(--skip sustained_load --skip concurrency_stress --skip profile:: --test-threads=2)
if [[ -n ${LOAD_SECONDS:-} ]]; then
    args=(--exact sustained_load)
fi
for version in "${versions[@]}"; do
    echo "::group::$backend $version"
    DB_TAG="$version" cargo test --locked -p "schedlock-$backend" --test cluster -- --ignored --nocapture "${args[@]}"
    echo "::endgroup::"
done
