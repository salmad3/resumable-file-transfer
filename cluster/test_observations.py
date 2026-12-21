"""Fail closed on stale coordination and incomplete measurements."""

import io
import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

from observations import complete, probes, record, routes
from paired import Pair, overlap


class Evidence(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)

    def test_overlapping_schedules(self):
        self.assertAlmostEqual(overlap([1, 11, 9.9], [1.1, 11.1, 9.9]), 9.7)
        self.assertEqual(overlap([0, 10, 10], [10, 20, 10]), 0)
        # Both commands started together but one guest spent ten seconds
        # warming up. They might have no overlapping arrivals at all.
        self.assertEqual(overlap([0, 10, 10], [0, 20, 10]), 0)
        with self.assertRaises(ValueError):
            overlap([0, 9, 10], [0, 11, 10])

    def test_commands_with_large_overhead_fail_closed(self):
        participants = [Pair(self.base, name) for name in ("transfer", "directory")]
        options = SimpleNamespace(tenants=50, seconds=10, rate=5, workers=16)

        def delayed(_):
            return {"passed": True, "elapsed_seconds": 12}, (0, 11)

        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(p.concurrent, options, delayed) for p in participants]
            for job in jobs:
                report = job.result(timeout=3)
                self.assertFalse(report["passed"])
                self.assertAlmostEqual(report["overlap_lower_bound_seconds"], 8.6)

    def test_stale_marker(self):
        a = Pair(self.base, "transfer")
        b = Pair(self.base, "directory")
        (b.local / "start.dead").touch()
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            a.meet("start", timeout=0.1)
        with self.assertRaises(FileExistsError):
            Pair(self.base, "transfer")

    def test_missing_sampler(self):
        sample = {"errors": 0, "samples": 10, "max_gap_s": 1}
        all_sources = dict.fromkeys(("host", "replication", "probes", "routes"), sample)
        self.assertTrue(complete(all_sources, 10))
        self.assertFalse(complete({}, 10))
        for name in all_sources:
            partial = all_sources.copy()
            del partial[name]
            self.assertFalse(complete(partial, 10))

    def test_failed_partner_preserves_local_audit(self):
        import partition

        peer = "directory" if partition.SCHEMA == "transfer" else "transfer"
        Pair(self.base, peer).finish({"workload": {"passed": False}})
        local = {"workload": {"passed": True}, "restore": {"verified": ["standby"]}}
        argv = [
            "partition.py",
            "--image",
            "unused",
            "--firmware",
            "unused",
            "--pair",
            str(self.base),
            "--seconds",
            "10",
        ]
        with (
            patch("sys.argv", argv),
            patch("partition.exercise", return_value=local),
            patch("partition.os.umask"),
            redirect_stdout(io.StringIO()) as output,
        ):
            self.assertEqual(partition.main(), 1)
        reported = json.loads(output.getvalue())
        saved = self.base / partition.SCHEMA / "result.json"
        self.assertEqual(json.loads(saved.read_text()), reported)
        self.assertFalse(reported["pair_completed"])
        self.assertTrue(reported["workload"]["passed"])
        self.assertEqual(reported["restore"]["verified"], ["standby"])
        self.assertIn("peer unavailable", reported["pair_error"])

    def test_two_labs(self):
        a = Pair(self.base, "transfer")
        b = Pair(self.base, "directory")
        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(p.meet, "start", 2) for p in (a, b)]
            for job in jobs:
                job.result(timeout=3)
        (a.local / "failed").touch()
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            b.meet("complete", timeout=2)

    def test_screen_stops_on_invalid_measurement(self):
        a = Pair(self.base, "transfer")
        options = SimpleNamespace(rate=5, workers=16)
        with (
            patch.object(a, "meet") as meet,
            self.assertRaisesRegex(RuntimeError, "05-transfer"),
        ):
            a.screen(options, lambda step: ({"passed": False}, (0, 10)))
        meet.assert_called_once_with("start-05-transfer-16")

    def test_partial_monitor_samples(self):
        with (
            patch("observations.scrape", return_value=(200, "")),
            self.assertRaises(ValueError),
        ):
            probes(0)
        with (
            patch("observations.metric", return_value={"go": 1}),
            self.assertRaises(ValueError),
        ):
            routes(0)

    def test_redacted_failure(self):
        done = Event()
        done.set()

        def fail():
            raise OSError("private data")

        path = self.base / "sample"
        result = record(path, fail, done)
        self.assertEqual(result["errors"], 1)
        self.assertNotIn("private data", path.read_text())
        self.assertEqual(json.loads(path.read_text())["error"], "OSError")
