"""Keep client evidence if the exporter or interrupted trial cannot report."""

import errno
import http.client
import io
import json
import os
import ssl
import stat
import sys
import time
import unittest
from contextlib import nullcontext, redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, current_thread, get_native_id
from types import SimpleNamespace
from unittest.mock import Mock, patch

import fleet
import traffic

KEYS = [b"a" * 64, b"b" * 64]
SUCCESS = ("ok", [("command", 1)] * 3, 0, 3, 1)


def exporter(c, go, rust, refusal=0):
    lines = [
        f'haproxy_server_sessions_total{{proxy="test",server="{lang}"}} {count}'
        for lang, count in zip(traffic.LANGUAGES, [c, go, rust], strict=True)
    ]
    if refusal is not None:
        lines.append(
            f'haproxy_server_sessions_total{{proxy="test",server="refusal"}} {refusal}'
        )
    return 200, "\n".join(lines)


def records(path):
    return [json.loads(row) for row in path.read_text().splitlines()]


class Clock:
    process_time = staticmethod(time.process_time)

    def __init__(self):
        self.now = 0

    def monotonic_ns(self):
        return self.now

    def time(self):
        return 1000 + self.now / fleet.SECOND

    def sleep(self, seconds):
        self.now += round(seconds * fleet.SECOND)


class WorkerTimeTests(unittest.TestCase):
    def test_worker_time_pairs_each_result_before_aggregation(self):
        totals = fleet.Totals()
        totals.outcomes["queue_full"] += 1
        self.assertIsNone(totals.report()["worker_ms"])
        # Longest dispatch, shortest work. The dropped slot never ran.
        for i, (status, lag, elapsed) in enumerate(
            [("ok", 19, 20), ("timeout", 0, 15), ("ok", 2, 10)]
        ):
            totals.record(i, (status, [], lag * 10**6, elapsed * 10**6, 0))
        report = totals.report()
        self.assertEqual(report["scheduled"], 4)
        self.assertEqual(report["completed"], 3)
        self.assertEqual(report["workflow_ms"]["p50"], 15)
        self.assertEqual(report["dispatch_ms"]["p50"], 2)
        self.assertEqual(
            report["worker_ms"],
            {"p50": 8, "p95": 15, "p99": 15, "max": 15, "mean": 8},
        )
        self.assertNotIn("worker_ms", totals.counts())


class CheckpointTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "events.jsonl"
        self.options = SimpleNamespace(
            rate=2, seconds=1, workers=2, proxy_metrics=9999, checkpoint=self.path
        )

    def trial(self, responses, **worker):
        with (
            patch("fleet.time", Clock()),
            patch.object(fleet.Workflow, "run", **worker),
            patch("traffic.scrape", side_effect=responses),
        ):
            return fleet.measure(self.options, None, KEYS)

    def test_create_exclusively_and_mirror_matching_aggregates(self):
        self.options.seconds = 3
        self.options.workers = 4
        self.options.checkpoint_stderr = True
        with redirect_stderr(io.StringIO()) as stderr:
            report = self.trial(
                [exporter(0, 0, 0), exporter(6, 6, 6)], return_value=SUCCESS
            )
        self.assertTrue(report["passed"])
        self.assertTrue(report["metrics_verified"])
        self.assertEqual(stat.S_IMODE(self.path.stat().st_mode), 0o600)
        rows = records(self.path)
        self.assertEqual(
            [r["phase"] for r in rows],
            ["start", "running", "running", "drained", "final"],
        )
        self.assertEqual(rows[0]["tenants"], 2)
        self.assertEqual(rows[0]["rate_per_second"] * rows[0]["scheduled_seconds"], 6)
        # Each checkpoint includes the arrival due on that tick.
        self.assertEqual([r["scheduled"] for r in rows], [0, 3, 5, 6, 6])
        self.assertEqual([r["elapsed_seconds"] for r in rows], [0, 1, 2, 2.5, 2.5])
        self.assertEqual(
            stderr.getvalue().splitlines(),
            ["checkpoint " + line for line in self.path.read_text().splitlines()],
        )
        for row in rows:
            self.assertEqual(row["run_id"], report["run_id"])
            self.assertEqual(
                row["scheduled"], row["completed"] + row["pending"] + row["dropped"]
            )
        self.assertEqual(rows[-1]["commands"], 18)
        with self.assertRaises(FileExistsError):
            self.trial([], return_value=SUCCESS)
        self.assertEqual(records(self.path), rows)

    def test_slow_flush_preserves_snapshots_and_bounds_pending_writes(self):
        sink = io.BytesIO()
        blocked = Event()
        release = Event()

        def flush():
            blocked.set()
            if not release.wait(3):
                raise TimeoutError("writer not released")

        total = fleet.Totals()
        progress = fleet.Checkpoints(sink, False, "test", total)
        clock = Clock()
        with (
            patch("fleet.time", clock),
            patch.object(sink, "flush", side_effect=flush) as flushes,
            progress.writing(False),
        ):
            try:
                progress.start(self.options, len(KEYS))
                self.assertTrue(blocked.wait(1))
                for _ in range(7):
                    total.outcomes["queue_full"] += 1
                    clock.sleep(1)
                    progress.emit("running")
                clock.sleep(1)
                with self.assertRaisesRegex(RuntimeError, "backlog"):
                    progress.emit("running")
            finally:
                release.set()
        rows = [json.loads(row) for row in sink.getvalue().splitlines()]
        self.assertEqual([r["dropped"] for r in rows], list(range(8)))
        self.assertEqual(flushes.call_count, 8)
        self.assertEqual(len(progress.writes), 8)

    def test_failed_final_checkpoint_cannot_certify_a_run(self):
        write = fleet.Checkpoints.write

        def fail_final(progress, record, queued):
            if record["phase"] == "final":
                raise OSError("failed flush")
            return write(progress, record, queued)

        self.options.proxy_metrics = None
        with (
            patch.object(fleet.Checkpoints, "write", fail_final),
            self.assertRaisesRegex(OSError, "failed flush"),
        ):
            self.trial([], return_value=SUCCESS)
        self.assertEqual(records(self.path)[-1]["phase"], "drained")

    def test_isolated_workers_and_checkpoint_writer_verify_their_own_masks(self):
        self.options.isolate_dispatch = True
        self.options.workers = 16
        masks = {}
        verified = set()
        caller = get_native_id()
        sampled = []
        interval = sys.getswitchinterval()

        def pin(pid, cpus):
            self.assertEqual(pid, 0)
            masks[get_native_id()] = cpus

        def read(pid):
            if pid:
                sampled.append(pid)
                return masks[pid]
            thread = get_native_id()
            if thread in masks:
                verified.add(thread)
            return masks.get(thread, {0, 1, 2})

        def run(*args):
            self.assertEqual(masks[caller], {2})
            self.assertEqual(len(verified), 18)
            self.assertEqual(masks[get_native_id()], {0, 1})
            return SUCCESS

        with (
            patch.object(fleet.os, "sched_setaffinity", pin, create=True),
            patch.object(fleet.os, "sched_getaffinity", read, create=True),
        ):
            report = self.trial([exporter(0, 0, 0), exporter(2, 2, 2)], side_effect=run)
        self.assertTrue(report["passed"])
        self.assertCountEqual(sampled, masks)
        self.assertEqual(sys.getswitchinterval(), interval)
        self.assertAlmostEqual(report["thread_switch_ms"], interval * 1000, places=6)
        self.assertEqual(masks.pop(caller), {0, 1, 2})
        self.assertTrue(all(mask == {0, 1} for mask in masks.values()))
        self.assertEqual(report["dispatch_affinity"]["worker_count"], 16)
        self.assertEqual(report["dispatch_affinity"]["scheduler"], [2])
        self.assertEqual(report["dispatch_affinity"]["workers"], [0, 1])
        self.assertEqual(report["dispatch_affinity"]["checkpoint_writer"], [0, 1])
        self.assertEqual(report["checkpoint_writes"], 3)
        for field in ("checkpoint_write_ms", "checkpoint_delay_ms"):
            self.assertGreaterEqual(report[field]["max"], 0)

    def test_drift_or_lost_thread_at_drain_invalidates_the_run(self):
        self.options.isolate_dispatch = True
        self.options.proxy_metrics = None
        for fault in ("worker", "writer", "scheduler", "missing"):
            with self.subTest(fault=fault):
                self.check_drift(fault)

    def check_drift(self, fault):
        masks = {}
        roles = {}
        caller = get_native_id()

        def pin(pid, cpus):
            tid = get_native_id()
            masks[tid] = cpus
            if tid == caller:
                roles[tid] = "scheduler"
            elif current_thread().name.startswith("checkpoint"):
                roles[tid] = "writer"
            else:
                roles[tid] = "worker"

        def read(pid):
            if not pid:
                return masks.get(get_native_id(), {0, 1, 2})
            if fault == "missing":
                raise ProcessLookupError
            return {0, 1, 2} if roles[pid] == fault else masks[pid]

        with (
            patch.object(fleet.os, "sched_setaffinity", pin, create=True),
            patch.object(fleet.os, "sched_getaffinity", read, create=True),
        ):
            report = self.trial([], return_value=SUCCESS)
        self.assertEqual(masks[caller], {0, 1, 2})
        self.assertFalse(report["passed"])
        self.assertEqual(report["ok"], 2)
        self.assertEqual(report["affinity_error"], "drain_verification_failed")
        self.assertNotIn("dispatch_affinity", report)
        final = records(self.path)[-1]
        self.assertEqual(final["phase"], "final")
        self.assertFalse(final["passed"])
        self.assertEqual(final["affinity_error"], report["affinity_error"])
        self.path.unlink()

    def test_abort_sink_failure_preserves_original_fault(self):
        self.options.proxy_metrics = None
        write = fleet.Checkpoints.write

        def fail_abort(progress, record, queued):
            if record["phase"] == "aborted":
                raise OSError("failed flush")
            return write(progress, record, queued)

        with (
            patch.object(fleet.Checkpoints, "write", fail_abort),
            self.assertRaises(ssl.SSLCertVerificationError) as error,
        ):
            self.trial([], side_effect=ssl.SSLCertVerificationError("certificate"))
        self.assertIsInstance(error.exception.__cause__, OSError)

    def test_affinity_mismatch_restores_caller_and_prevents_traffic(self):
        self.options.isolate_dispatch = True
        original = {0, 1, 2}
        with (
            patch.object(fleet.os, "sched_setaffinity", create=True) as set_mask,
            patch.object(
                fleet.os, "sched_getaffinity", return_value=original, create=True
            ),
            patch.object(fleet.Workflow, "run") as worker,
            self.assertRaisesRegex(RuntimeError, "verify client CPU affinity"),
        ):
            fleet.measure(self.options, None, KEYS)
        worker.assert_not_called()
        set_mask.assert_called_with(0, original)
        self.assertEqual(records(self.path), [])

    def test_stderr_only_and_status_when_final_scrape_fails(self):
        command = [
            "fleet.py",
            "run",
            "--host",
            "127.0.0.1",
            "--port",
            "9443",
            "--ca-file",
            "cert",
            "--accounts",
            "accounts",
            "--proxy-metrics",
            "9111",
            "--rate",
            "2",
            "--seconds",
            "1",
            "--checkpoint-stderr",
        ]
        mask = os.umask(0o077)
        self.addCleanup(os.umask, mask)
        with (
            patch.object(sys, "argv", command),
            patch("fleet.time", Clock()),
            patch("fleet.credentials", return_value=KEYS),
            patch("fleet.Endpoint"),
            patch.object(fleet.Workflow, "run", return_value=SUCCESS),
            patch(
                "traffic.scrape",
                side_effect=[exporter(0, 0, 0), TimeoutError("private")],
            ),
            redirect_stdout(io.StringIO()) as stdout,
            redirect_stderr(io.StringIO()) as stderr,
        ):
            self.assertEqual(fleet.main(), 1)
        report = json.loads(stdout.getvalue())
        self.assertNotIn("private", stdout.getvalue() + stderr.getvalue())
        self.assertFalse(report["passed"])
        self.assertFalse(report["metrics_verified"])
        self.assertEqual(report["metrics_error"], "final_timeout")
        self.assertEqual(report["scheduled"], report["ok"])
        self.assertEqual(report["commands"], 6)
        self.assertNotIn("routed_sessions", report)
        final = json.loads(
            stderr.getvalue().splitlines()[-1].removeprefix("checkpoint ")
        )
        self.assertEqual(final["metrics_error"], "final_timeout")
        self.assertFalse(final["passed"])

    def test_drained_before_terminal_scrape(self):
        started = False

        def lose_exporter(port):
            nonlocal started
            if not started:
                started = True
                return exporter(0, 0, 0)
            saved = records(self.path)[-1]
            self.assertEqual(saved["phase"], "drained")
            self.assertEqual(saved["ok"], 2)
            self.assertNotIn("passed", saved)
            return 200, ""

        report = self.trial(lose_exporter, return_value=SUCCESS)
        self.assertFalse(report["passed"])
        self.assertEqual(report["metrics_error"], "final_incomplete")
        self.assertEqual(report["intervals"][0]["ok"], 2)

    def test_missing_initial_scrape_aborts_without_traffic(self):
        with (
            self.assertRaises(traffic.CounterError),
            patch("traffic.scrape", side_effect=http.client.IncompleteRead(b"private")),
            patch.object(fleet.Workflow, "run") as worker,
        ):
            fleet.measure(self.options, None, KEYS)
        worker.assert_not_called()
        event = records(self.path)[-1]
        self.assertEqual(event["phase"], "aborted")
        self.assertFalse(event["passed"])
        self.assertEqual(event["scheduled"], 0)
        self.assertEqual(event["metrics_error"], "initial_transport")
        self.assertNotIn("private", self.path.read_text())

    def test_external_without_exporter_does_not_claim_routing_coverage(self):
        self.options.proxy_metrics = None
        report = self.trial([], return_value=SUCCESS)
        self.assertTrue(report["passed"])
        self.assertFalse(report["metrics_verified"])
        self.assertFalse(records(self.path)[-1]["metrics_verified"])
        self.assertNotIn("routed_sessions", report)

    def test_reject_bad_evidence_while_retaining_totals(self):
        valid = exporter(1, 1, 1)
        for response, reason in (
            (exporter(0, 5, 4), "counter_reset"),
            (exporter(1, 4, 4), "missing_route"),
            (exporter(3, 3, 2), "session_mismatch"),
            ((503, "unavailable"), "final_http"),
            ((200, valid[1] + "\n" + valid[1]), "final_duplicate"),
            (
                (200, valid[1].replace('proxy="test"', 'proxy="other"', 1)),
                "final_mixed_proxy",
            ),
            (exporter("NaN", 3, 3), "final_malformed"),
            (exporter("7 3", 3, 3), "final_malformed"),
            (exporter("0_3", 3, 3), "final_malformed"),
            (exporter("1.5", 3, 3), "final_malformed"),
            (exporter(-1, 3, 3), "final_malformed"),
            (exporter("1e100", 3, 3), "final_malformed"),
            (ConnectionRefusedError(), "final_transport"),
        ):
            with self.subTest(reason=reason):
                report = self.trial([valid, response], return_value=SUCCESS)
                self.assertFalse(report["passed"])
                self.assertEqual(report["metrics_error"], reason)
                self.assertEqual(report["commands"], 6)
                self.assertEqual(records(self.path)[-1]["metrics_error"], reason)
                self.path.unlink()

    def test_refusal_counter_cannot_mask_missing_sessions_or_extra_traffic(self):
        with (
            self.assertRaisesRegex(traffic.CounterError, "missing_refusal"),
            patch("traffic.scrape", return_value=exporter(1, 2, 3, None)),
        ):
            traffic.session_snapshot(9111)

        for sessions, refusal, reason in (
            (1, 10, "refusal_session"),
            (2, 10, "refusal_session"),
            (2, 6, "counter_reset"),
            (2, None, "final_missing_refusal"),
        ):
            with self.subTest(sessions=sessions, refusal=refusal):
                self.path.unlink(missing_ok=True)
                report = self.trial(
                    [
                        exporter(0, 0, 0, 7),
                        exporter(sessions, sessions, sessions, refusal),
                    ],
                    return_value=SUCCESS,
                )
                self.assertFalse(report["passed"])
                self.assertFalse(report["metrics_verified"])
                self.assertEqual(report["metrics_error"], reason)
                if reason == "refusal_session":
                    self.assertEqual(report["refusal_sessions"], 3)
                    self.assertEqual(
                        report["routed_sessions"],
                        dict.fromkeys(traffic.LANGUAGES, sessions),
                    )

    def test_proxy_switch_invalidates_matching_deltas(self):
        # These counters would otherwise account for every command.
        _, final = exporter(3, 3, 3)
        replacement = final.replace('proxy="test"', 'proxy="private-name"')
        report = self.trial(
            [exporter(1, 1, 1), (200, replacement)], return_value=SUCCESS
        )
        self.assertEqual(report["commands"], 6)
        self.assertEqual(report["ok"], 2)
        self.assertFalse(report["passed"])
        self.assertFalse(report["metrics_verified"])
        self.assertEqual(report["metrics_error"], "proxy_changed")
        self.assertNotIn("routed_sessions", report)
        self.assertEqual(records(self.path)[-1]["metrics_error"], "proxy_changed")
        self.assertNotIn("private-name", self.path.read_text())

    def test_unlabeled_counts_only_support_single_scrapes(self):
        _, body = exporter(1, 2, 3)
        for label in ("", 'proxy="",', 'proxy=" ",'):
            with (
                self.subTest(label=label),
                patch(
                    "traffic.scrape",
                    return_value=(200, body.replace('proxy="test",', label)),
                ),
            ):
                self.assertEqual(traffic.sessions(9111), {"c": 1, "go": 2, "rust": 3})
                with self.assertRaisesRegex(traffic.CounterError, "missing_proxy"):
                    traffic.session_snapshot(9111)

    def test_verification_failure_stops_trial(self):
        with self.assertRaises(ssl.SSLCertVerificationError):
            self.trial(
                [exporter(0, 0, 0)], side_effect=ssl.SSLCertVerificationError("private")
            )
        event = records(self.path)[-1]
        self.assertEqual(event["phase"], "aborted")
        self.assertEqual(event["reason"], "certificate")
        self.assertFalse(event["passed"])
        self.assertNotIn("private", self.path.read_text())

    def test_large_counter_deltas_are_exact(self):
        before = 2**53
        report = self.trial(
            [exporter(before, 0, 0), exporter(before + 1, "2e+0", "3.0")],
            return_value=SUCCESS,
        )
        self.assertTrue(report["passed"])
        self.assertEqual(report["routed_sessions"], {"c": 1, "go": 2, "rust": 3})

    def test_slow_accounting_cannot_move_the_next_deadline(self):
        clock, pool = Clock(), Mock()
        self.options.rate = 4
        self.options.seconds = 2
        self.options.proxy_metrics = None
        submitted = []
        recorded = fleet.Totals.record

        def submit(_run, index, due):
            submitted.append((index, due, clock.now))
            job = Mock()
            job.done.return_value = True
            job.result.return_value = SUCCESS
            return job

        def slow_once(totals, tenant, result):
            if clock.now == 750_000_000:
                clock.now += 300_000_001
            recorded(totals, tenant, result)

        pool.submit.side_effect = submit
        with (
            patch("fleet.time", clock),
            patch("fleet.prepare_workers"),
            patch.object(fleet.Totals, "record", slow_once),
            patch("fleet.wait", side_effect=lambda jobs, **kw: (set(jobs), set())),
            patch(
                "fleet.ThreadPoolExecutor",
                side_effect=[fleet.ThreadPoolExecutor(1), nullcontext(pool)],
            ),
        ):
            report = fleet.measure(self.options, None, KEYS)
        self.assertEqual(
            submitted,
            [(i, i * 250_000_000, i * 250_000_000) for i in range(8) if i != 4],
        )
        self.assertFalse(report["passed"])
        self.assertEqual(report["scheduled"], 8)
        self.assertEqual(report["ok"], 7)
        self.assertEqual(report["failures"], {"scheduler_late": 1})
        miss = report["first_miss"]["scheduler_late"]
        self.assertEqual(miss["index"], 4)
        self.assertEqual(miss["wake_lag_ns"], 50_000_001)
        rows = records(self.path)
        self.assertEqual(
            [r["phase"] for r in rows], ["start", "running", "drained", "final"]
        )
        self.assertEqual(
            (rows[1]["completed"], rows[1]["pending"], rows[1]["scheduled"]), (3, 1, 4)
        )
        for row in rows:
            self.assertEqual(
                row["completed"] + row["pending"] + row["dropped"], row["scheduled"]
            )

    def test_queue_drops_and_hung_drain(self):
        clock = Clock()
        executor = Mock()
        jobs = [Mock(), Mock()]
        for job in jobs:
            job.done.return_value = False
            job.result.return_value = SUCCESS
        executor.submit.side_effect = jobs
        self.options.proxy_metrics = None
        self.options.rate = 4
        self.options.workers = 1

        def wait(jobs, timeout, return_when):
            clock.sleep(timeout)
            return (
                (set(jobs), set())
                if clock.now >= 2 * fleet.SECOND
                else (set(), set(jobs))
            )

        with (
            patch("fleet.time", clock),
            patch("fleet.wait", side_effect=wait),
            patch(
                "fleet.ThreadPoolExecutor",
                side_effect=[fleet.ThreadPoolExecutor(1), nullcontext(executor)],
            ),
            patch("fleet.prepare_workers"),
        ):
            report = fleet.measure(self.options, None, KEYS)
        self.assertFalse(report["passed"])
        rows = records(self.path)
        self.assertEqual(report["completed"], 2)
        self.assertEqual(report["intervals"][0]["completed"], 2)
        self.assertEqual(rows[1]["elapsed_seconds"], 1)
        self.assertEqual(rows[1]["scheduled"], 4)
        self.assertEqual(rows[1]["dropped"], 2)
        self.assertEqual(rows[1]["pending"], 2)
        self.assertEqual(rows[1]["completed"], 0)
        self.assertEqual(rows[-1]["completed"], 2)
        self.assertEqual(rows[-1]["pending"], 0)
        self.assertEqual(rows[-1]["failures"], {"queue_full": 2})

    def test_socket_and_backend_failures_are_distinct_without_leaking_data(self):
        for response, reason in (
            (b"ERR IO\n", "backend_io"),
            (OSError(errno.EADDRNOTAVAIL, "private"), "local_address"),
            (ConnectionRefusedError("private"), "refused"),
            (ConnectionResetError("private"), "reset"),
            (BrokenPipeError("private"), "broken_pipe"),
            (ssl.SSLError("private"), "tls"),
            (fleet.EmptyReply("private"), "empty_reply"),
            (OSError("private"), "other_socket"),
        ):
            with self.subTest(reason=reason):
                endpoint = Mock()
                endpoint.exchange.side_effect = [response]
                result = fleet.Workflow(endpoint, KEYS, "trial").run(
                    0, time.monotonic_ns()
                )
                totals = fleet.Totals()
                totals.record(0, result)
                report = totals.report()
                self.assertEqual(report["io_causes"], {reason: 1})
                self.assertEqual(report["failures"], {"transport_or_io": 1})
                self.assertNotIn("private", json.dumps(report))
                self.assertNotIn(KEYS[0].decode(), json.dumps(report))
