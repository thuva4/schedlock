#!/usr/bin/env bash
set -euo pipefail

package=${1:-core}
threshold=()
case "$package" in
    core)
        tests=(--lib --tests)
        threshold=(--fail-under-lines 85)
        ;;
    postgres|mariadb)
        tests=(--test cluster -- --ignored --skip sustained_load --skip concurrency_stress --skip profile:: --test-threads=2)
        ;;
    *) echo "Expected core, postgres or mariadb" >&2; exit 2 ;;
esac

cargo llvm-cov --locked --all-features -p "schedlock-$package" --no-report "${tests[@]}"
output="target/coverage/$package"
mkdir -p "$output"
# Exclude the shared test harness and any other workspace crates linked into this binary.
filter='/src/conformance(/|[.]rs$)'
for other in core postgres mariadb; do
    if [[ $package != "$other" ]]; then
        filter+="|/schedlock-$other/"
    fi
done
report=(cargo llvm-cov report --ignore-filename-regex "$filter")
"${report[@]}" --lcov --output-path "$output/lcov.info"
"${report[@]}" | tee "$output/summary.txt"
if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
    {
        echo "### schedlock-$package"
        echo '```text'
        cat "$output/summary.txt"
        echo '```'
    } >> "$GITHUB_STEP_SUMMARY"
fi
if (( ${#threshold[@]} )); then
    "${report[@]}" "${threshold[@]}" > /dev/null
fi
