import csv
import io
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from capacity_report import host_samples, report


HOST = """1000000 cpu 10 0 20 100 30 0 0 0 5 0
1000000 8 0 sda 20 0 100 90 22 0 80 30 0 80 100
3000000 cpu 50 0 30 130 45 0 0 5 25 0
3000000 8 0 sda 22 0 4100 100 25 0 2080 60 0 100 200
"""


class CapacityReportTests(unittest.TestCase):
    def test_host_rates_use_elapsed_time_and_exclude_guest_double_counting(self):
        row, = host_samples(HOST.splitlines())
        self.assertEqual(row["cpu_busy_pct"], 50)
        self.assertEqual(row["iowait_pct"], 15)
        self.assertEqual(row["steal_pct"], 5)
        self.assertEqual(row["read_MB_s"], 1.024)
        self.assertEqual(row["write_MB_s"], 0.512)
        self.assertEqual(row["read_ms"], 5)
        self.assertEqual(row["write_ms"], 10)

    def test_crash_exclusion_backlog_empty_interval_and_drain(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "phase.txt").write_text("1000000 120 2")
            (root / "host.txt").write_text(HOST)
            (root / "database.csv").write_text(
                "timestamp_us,lock_waiters,io_waiters,deadlocks,log_bytes,row_waits,row_wait_ms\n"
                "1000000,0,,0,500,2,10\n3000000,3,,0,2000500,8,30\n"
            )
            header = "timestamp_us,operation,jobs,elapsed_us\n"
            (root / "batches-1.csv").write_text(header + "1100000,submit,120,3000\n")
            (root / "batches-2.csv").write_text(
                header + "900000,complete,1,200\n1200000,claim,120,4000\n"
                "1400000,effect,120,2000\n1500000,complete,100,7000\n"
                "3200000,complete,20,3000\n"
            )
            with redirect_stdout(io.StringIO()) as output:
                report(root)
            with (root / "queue.csv").open() as file:
                rows = list(csv.DictReader(file))
            self.assertEqual([r["outstanding"] for r in rows], ["20", "20", "0"])
            self.assertEqual(rows[0]["complete_mean_ms"], "7.0")
            self.assertEqual(rows[1]["complete_mean_ms"], "")
            self.assertIn("row lock waits 6 (20 ms total)", output.getvalue())
            self.assertIn("redo generation 1.0 MB/s", output.getvalue())


if __name__ == "__main__":
    unittest.main()
