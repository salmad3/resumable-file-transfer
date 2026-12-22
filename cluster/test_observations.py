"""Fail closed on stale coordination and incomplete measurements."""

import io
import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext, redirect_stdout
from itertools import chain, repeat
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch

from observations import complete, probes, record, routes
from paired import Pair, PeerUnavailable, overlap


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
        participants = [
            Pair(self.base, name, scenario="ingress")
            for name in ("transfer", "directory")
        ]
        options = SimpleNamespace(tenants=50, seconds=10, rate=5, workers=16)

        def delayed(_):
            return {"passed": True, "elapsed_seconds": 12}, (0, 11)

        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(p.concurrent, options, delayed) for p in participants]
            for job in jobs:
                report = job.result(timeout=3)
                self.assertFalse(report["passed"])
                self.assertAlmostEqual(report["overlap_lower_bound_seconds"], 8.6)

    def test_impossible_guest_times_preserve_both_failed_reports(self):
        options = SimpleNamespace(tenants=50, seconds=10, rate=5, workers=16)
        for elapsed in (0, 10):
            folder = self.base / str(elapsed)
            folder.mkdir()
            a = Pair(folder, "transfer", scenario="guest")
            b = Pair(folder, "directory", scenario="guest")

            def client(seconds, end):
                return {"elapsed_seconds": seconds, "ok": 50, "passed": True}, (0, end)

            with ThreadPoolExecutor(2) as pool:
                first = pool.submit(
                    a.concurrent, options, lambda _, delay=elapsed: client(delay, 9)
                )
                second = pool.submit(b.concurrent, options, lambda _: client(10, 11))
                for job in (first, second):
                    report = job.result(timeout=3)
                    self.assertFalse(report["passed"])
                    self.assertEqual(report["ok"], 50)
                    self.assertEqual(
                        report["pair_error"], "invalid client timing envelope"
                    )
                    self.assertNotIn("overlap_lower_bound_seconds", report)

    def test_failed_drain_retains_measurements_and_blocks_restore(self):
        pair = Pair(self.base, "transfer", scenario="ingress")
        options = SimpleNamespace(tenants=50, seconds=10, rate=5, workers=16)
        result = {"passed": True, "elapsed_seconds": 10, "ok": 50}
        with patch.object(pair, "meet", side_effect=[None, PeerUnavailable("drain")]):
            report = pair.concurrent(options, lambda _: (result, (1, 12)))
        pair.finish({"workload": report})
        self.assertFalse(report["passed"])
        self.assertEqual(report["ok"], 50)
        self.assertEqual(report["pair_error"], "drain")
        self.assertNotIn("overlap_lower_bound_seconds", report)
        self.assertTrue((pair.local / "failed").is_file())

    def test_mismatched_drills_cannot_acknowledge_each_other(self):
        a = Pair(self.base, "transfer", scenario="ingress")
        b = Pair(self.base, "directory", scenario="writer")
        for peer in (a, b):
            with self.assertRaisesRegex(PeerUnavailable, "scenarios differ"):
                peer.meet("ready-4800-120-40-16", timeout=1)
            self.assertFalse(list(peer.local.glob("ack-*")))

    def test_guest_pair_binds_the_fault_and_configuration(self):
        from partition import pair_scenario

        names = {
            pair_scenario(
                SimpleNamespace(
                    power_loss=power_loss,
                    reference=reference,
                    screen=screen,
                    image=Path(image),
                    separate_wal=separate,
                    isolate_dispatch=isolate,
                    commit_delay_us=delay,
                    no_ext4_batching=immediate,
                )
            )
            for power_loss in (False, True)
            for reference in (False, True)
            for screen in (False, True)
            for image in ("disk.raw", "disk.qcow2")
            for separate in (False, True)
            for isolate in (False, True)
            for delay in (4000, 8000)
            for immediate in (False, True)
        }
        self.assertEqual(len(names), 256)
        self.assertTrue(names.isdisjoint({"ingress", "writer"}))

    def test_stale_marker(self):
        a = Pair(self.base, "transfer", scenario="ingress")
        b = Pair(self.base, "directory", scenario="ingress")
        (b.local / "ingress-start.dead").touch()
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            a.meet("start", timeout=0.1)
        with self.assertRaises(FileExistsError):
            Pair(self.base, "transfer", scenario="ingress")

    def test_sample_gap_is_checked_before_rounding(self):
        done = Event()
        done.set()
        for gap, valid in ((2.5, True), (2.5004, False)):
            clock = chain([0], repeat(gap))
            with patch("observations.time.monotonic", side_effect=clock):
                summary = record(self.base / str(gap), lambda: {}, done)
            sources = dict.fromkeys(
                ("host", "replication", "probes", "routes"), summary
            )
            self.assertEqual(complete(sources, 1), valid)

    def test_slow_evidence_flush_counts_toward_the_gap(self):
        now = 0.0

        def advance(seconds):
            nonlocal now
            now += seconds

        stream = io.StringIO()
        path = Mock()
        path.open.return_value = nullcontext(stream)
        done = Mock()
        done.is_set.side_effect = [False, True]
        done.wait.side_effect = advance
        delays = iter([3.1, 3.5])
        with (
            patch("observations.time.monotonic", side_effect=lambda: now),
            patch.object(stream, "flush", side_effect=lambda: advance(next(delays))),
        ):
            summary = record(path, lambda: {}, done)

        first, last = map(json.loads, stream.getvalue().splitlines())
        self.assertIsNone(first["previous_write_ms"])
        self.assertEqual(first["duration_ms"], 0)
        self.assertEqual(last["previous_write_ms"], 3100)
        self.assertEqual(last["late_ms"], 0)
        self.assertAlmostEqual(last["monotonic"] - first["monotonic"], 3.2)
        self.assertEqual(summary["max_write_ms"], 3500)
        self.assertAlmostEqual(summary["max_gap_s"], 3.5)
        sources = dict.fromkeys(("host", "replication", "probes", "routes"), summary)
        self.assertFalse(complete(sources, 1))

    def test_challenge_without_scenario_is_rejected(self):
        a = Pair(self.base, "transfer", scenario="ingress")
        a.peer.mkdir()
        (a.peer / "ingress-start.unknown").touch()
        with self.assertRaisesRegex(PeerUnavailable, "missing peer scenario"):
            a.meet("start", timeout=1)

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
        Pair(self.base, peer, scenario="guest-partition-tuned-qcow2-sustained").finish(
            {"workload": {"passed": False}}
        )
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
        a = Pair(self.base, "transfer", scenario="ingress")
        b = Pair(self.base, "directory", scenario="ingress")
        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(p.meet, "start", 2) for p in (a, b)]
            for job in jobs:
                job.result(timeout=3)
        (a.local / "failed").touch()
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            b.meet("complete", timeout=2)

    def test_screen_stops_on_invalid_measurement(self):
        a = Pair(self.base, "transfer", scenario="ingress")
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
            app = Mock(traffic=0)
            app.refusal.poll.return_value = None
            routes(app)

    def test_dead_refusal_listener_fails_the_route_sample(self):
        app = Mock(traffic=0)
        app.refusal.poll.return_value = 1
        with self.assertRaisesRegex(RuntimeError, "refusal listener exited"):
            routes(app)

        app.refusal.poll.return_value = None
        app.check_refusal.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            routes(app)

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
