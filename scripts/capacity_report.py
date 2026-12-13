"""Summarize the sustained load phase, including drain, even on a failed run."""
import csv
import math
import sys
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean

STAGES = ("submit", "claim", "effect", "complete")


def percentile(values, pct):
    return sorted(values)[math.ceil(len(values) * pct / 100) - 1]


def host_samples(lines):
    """Delta Linux counters. Omit guest ticks already counted in user/nice."""
    snapshots = defaultdict(dict)
    for line in lines:
        stamp, *fields = line.split()
        sample = snapshots[int(stamp)]
        if fields[0] == "cpu":
            sample["cpu"] = list(map(int, fields[1:9]))
        else:
            # diskstats fields after major, minor, name. Sectors are 512 bytes.
            sample[fields[2]] = [int(fields[i]) for i in (3, 5, 6, 7, 9, 10)]
    pairs = list(snapshots.items())
    for (t0, prev), (t1, curr) in zip(pairs, pairs[1:]):
        seconds = (t1 - t0) / 1e6
        ticks = [b - a for a, b in zip(prev["cpu"], curr["cpu"])]
        total = sum(ticks)
        if total <= 0:
            continue
        deltas = [[b - a for a, b in zip(prev[k], curr[k])]
                  for k in (curr.keys() & prev.keys()) - {"cpu"}]
        if not deltas:
            raise ValueError("No physical disks found in host samples")
        reads, read_sectors, read_ms, writes, write_sectors, write_ms = map(sum, zip(*deltas))
        yield {
            "timestamp_us": t1,
            "cpu_busy_pct": 100 * (total - ticks[3] - ticks[4] - ticks[7]) / total,
            "iowait_pct": 100 * ticks[4] / total,
            "steal_pct": 100 * ticks[7] / total,
            "read_MB_s": read_sectors * 512 / seconds / 1e6,
            "write_MB_s": write_sectors * 512 / seconds / 1e6,
            "read_ms": read_ms / reads if reads else None,
            "write_ms": write_ms / writes if writes else None,
        }


def batches(folder, start):
    stages = {name: [] for name in STAGES}
    by_second = defaultdict(Counter)
    for path in folder.glob("batches-*.csv"):
        with path.open() as file:
            for row in csv.DictReader(file):
                elapsed = int(row["timestamp_us"]) - start
                if elapsed < 0:  # exclude the worker crash and its replay
                    continue
                name, count = row["operation"], int(row["jobs"])
                stages[name].append((count, int(row["elapsed_us"])))
                bucket = by_second[elapsed // 1_000_000 + 1]
                bucket[name] += count
                bucket[name + "_batches"] += 1
                bucket[name + "_us"] += int(row["elapsed_us"])
    return stages, by_second


def timeline(by_second, duration):
    totals = Counter()
    for second in range(1, max([duration, *by_second]) + 1):
        counts = by_second.get(second, Counter())
        totals.update(counts)
        timing = {}
        for name in STAGES:
            n = counts[name + "_batches"]
            timing[name + "_batches"] = n
            timing[name + "_mean_ms"] = counts[name + "_us"] / n / 1000 if n else None
        yield {
            "second": second,
            **{name: counts[name] for name in STAGES},
            "outstanding": totals["submit"] - totals["complete"],
            "unclaimed": totals["submit"] - totals["claim"],
            "in_flight": totals["claim"] - totals["complete"],
            **timing,
        }


def write_csv(path, rows):
    with path.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


def report(folder):
    start, total, duration = map(int, (folder / "phase.txt").read_text().split())
    stages, counts = batches(folder, start)
    queue = list(timeline(counts, duration))
    write_csv(folder / "queue.csv", queue)
    print("\n### Sustained benchmark diagnostics\n")
    print(f"Outstanding jobs at {duration}s by client acknowledgement "
          f"**{queue[duration-1]['outstanding']:,}**. "
          f"Peak **{max(row['outstanding'] for row in queue):,}**. "
          f"Final **{queue[-1]['outstanding']:,}**.\n")
    print("Successful nonempty batches through drain. Client latency includes pool and commit time.\n")
    print("| Operation | Jobs | Batches | Mean jobs | p95 jobs | p50 ms | p95 ms | p99 ms |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for name, events in stages.items():
        if not events:
            print(f"| {name} | No samples | | | | | | |")
            continue
        sizes, times = zip(*events)
        latency = " | ".join(f"{percentile(times, pct) / 1000:.2f}" for pct in (50, 95, 99))
        print(f"| {name} | {sum(sizes):,} | {len(events):,} | {mean(sizes):.1f} "
              f"| {percentile(sizes, 95)} | {latency} |")

    host = list(host_samples((folder / "host.txt").read_text().splitlines()))
    if host:
        for row in host:
            row["elapsed_s"] = (row["timestamp_us"] - start) / 1e6
        write_csv(folder / "host.csv", host)
        print("\n| Runner (one-second samples) | Mean | p95 | Peak |")
        print("|---|---:|---:|---:|")
        for key in ("cpu_busy_pct", "iowait_pct", "steal_pct", "read_MB_s", "write_MB_s",
                    "read_ms", "write_ms"):
            values = [r[key] for r in host if r[key] is not None]
            if values:
                print(f"| {key} | {mean(values):.2f} | {percentile(values, 95):.2f} | {max(values):.2f} |")

    with (folder / "database.csv").open() as file:
        db = list(csv.DictReader(file))
    if len(db) < 2 or not all(r["log_bytes"] and r["lock_waiters"] for r in db):
        raise ValueError("Missing database counters. Check the sample errors in the job log.")

    def change(key):
        return int(db[-1][key]) - int(db[0][key])

    elapsed = (int(db[-1]["timestamp_us"]) - int(db[0]["timestamp_us"])) / 1e6
    print(f"\n- Peak sampled lock waiters {max(int(r['lock_waiters']) for r in db)}")
    print(f"- Deadlocks {change('deadlocks')}")
    if db[0]["row_waits"]:
        print(f"- InnoDB row lock waits {change('row_waits'):,} ({change('row_wait_ms'):,} ms total)")
    if db[0]["io_waiters"]:
        print(f"- Peak sampled PostgreSQL I/O waiters {max(int(r['io_waiters']) for r in db)}")
    print(f"- WAL or redo generation {change('log_bytes') / elapsed / 1e6:.1f} MB/s")
    if not host and sys.platform.startswith("linux"):
        raise ValueError("No Linux runner samples")
    if any(sum(count for count, _ in events) != total for events in stages.values()):
        raise ValueError("Incomplete batch data or unexpected retry. Inspect the benchmark log.")


if __name__ == "__main__":
    report(Path(sys.argv[1]))
