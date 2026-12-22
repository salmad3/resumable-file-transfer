"""Check protocol failures, routing coverage and the arrival denominator."""

import os
import socket
import ssl
import stat
import subprocess
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

import fleet

KEYS = [b"a" * 64, b"b" * 64]


class Provision(unittest.TestCase):
    def test_tenant_manifest_and_separate_probe(self):
        with TemporaryDirectory() as directory:
            base = Path(directory) / "fresh"
            mask = os.umask(0o022)
            try:
                fleet.provision(base, 10000)
            finally:
                os.umask(mask)
            keys = fleet.credentials(base / "accounts")
            self.assertEqual(len(keys), 10000)
            rows = (base / "manifest").read_text().splitlines()
            probe = (base / "probe.key").read_bytes().strip()
            self.assertNotIn(probe, keys)
            self.assertEqual(len(rows), 10001)
            self.assertEqual(rows[-1], f"{sha256(probe).hexdigest()} probe observer")
            for i, key in enumerate(keys):
                self.assertEqual(rows[i], f"{sha256(key).hexdigest()} fleet{i} client")
            for path in base.iterdir():
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            with self.assertRaises(FileExistsError):
                fleet.provision(base, 2)

    def test_refuse_insecure_or_repeated_keys(self):
        with TemporaryDirectory() as directory:
            base = Path(directory) / "fresh"
            fleet.provision(base, 2)
            path = base / "accounts"
            link = base / "link"
            link.symlink_to(path)
            with self.assertRaises(OSError):
                fleet.credentials(link)
            path.chmod(0o640)
            with self.assertRaises(ValueError):
                fleet.credentials(path)
            path.chmod(0o600)
            path.write_bytes((KEYS[0] + b"\n") * 2)
            with self.assertRaises(ValueError):
                fleet.credentials(path)

    def test_only_numeric_private_test_addresses(self):
        for host in ("127.0.0.1", "10.1.2.3", "172.31.0.1", "192.168.0.1"):
            self.assertEqual(fleet.private_host(host), host)
        for host in ("localhost", "0.0.0.0", "172.32.0.1", "169.254.0.1", "::1"):
            with self.assertRaises(ValueError):
                fleet.private_host(host)
        with self.assertRaises(ValueError):
            fleet.Endpoint("127.0.0.1", 443, None)


class Loopback(unittest.TestCase):
    def test_tls_reply_bounds(self):
        with (
            TemporaryDirectory() as d,
            socket.socket() as listener,
            ThreadPoolExecutor(1) as pool,
        ):
            base = Path(d)
            cert = base / "server.crt"
            key = base / "server.key"
            subprocess.run(
                [
                    "openssl",
                    "req",
                    "-x509",
                    "-newkey",
                    "ec",
                    "-pkeyopt",
                    "ec_paramgen_curve:prime256v1",
                    "-nodes",
                    "-days",
                    "1",
                    "-subj",
                    "/CN=localhost",
                    "-addext",
                    "subjectAltName=IP:127.0.0.1",
                    "-keyout",
                    key,
                    "-out",
                    cert,
                ],
                check=True,
                capture_output=True,
                timeout=10,
            )
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(cert, key)
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            listener.settimeout(5)
            endpoint = fleet.Endpoint("127.0.0.1", listener.getsockname()[1], cert)

            def reply(data):
                raw, _ = listener.accept()
                with raw:
                    raw.settimeout(5)
                    with ctx.wrap_socket(raw, server_side=True) as conn:
                        self.assertEqual(conn.version(), "TLSv1.3")
                        self.assertEqual(conn.recv(1), b"x")
                        conn.sendall(data)

            with self.assertRaises(TimeoutError):
                endpoint.exchange(b"x", time.monotonic_ns() - 1)
            for length in (fleet.profile.MAX_REPLY, fleet.profile.MAX_REPLY + 1):
                data = b"x" * length
                thread = pool.submit(reply, data)
                deadline = time.monotonic_ns() + 5 * fleet.SECOND
                if length > fleet.profile.MAX_REPLY:
                    with self.assertRaisesRegex(ValueError, "oversized"):
                        endpoint.exchange(b"x", deadline)
                else:
                    response = endpoint.exchange(b"x", deadline)
                    self.assertEqual(response, data)
                    self.assertEqual(len(response.phases), 3)
                    self.assertTrue(all(t >= 0 for t in response.phases))
                    samples = fleet.Samples()
                    samples.phases.append(response.phases)
                    samples.append(("reply", sum(response.phases)))
                    totals = fleet.Totals()
                    totals.record(0, ("ok", samples, 0, sum(response.phases), 1))
                    report = totals.report()
                    self.assertEqual(report["timed_replies"], 1)
                    self.assertEqual(
                        set(report["command_phase_ms"]),
                        {"tls", "connect", "request_reply"},
                    )
                thread.result()


class Clock:
    process_time = staticmethod(time.process_time)

    def __init__(self, late=0):
        self.now = 0
        self.naps = 0
        self.late = late

    def monotonic_ns(self):
        return self.now

    def sleep(self, seconds):
        self.naps += 1
        # Wake one nanosecond early once. The scheduler must wait again.
        self.now += round(seconds * fleet.SECOND) + (
            -1 if self.naps == 1 else self.late
        )


class Scheduling(unittest.TestCase):
    def trial(self, counters, late=0):
        options = SimpleNamespace(rate=2, seconds=1, workers=1, proxy_metrics=9999)
        snapshot = {"c": 0, "go": 0, "rust": 0, "refusal": 0}
        counters = {"refusal": 0, **counters}
        result = ("ok", [("step", 1)] * 3, 0, 3, 1)
        with (
            patch(
                "fleet.session_snapshot",
                side_effect=[("trial", snapshot), ("trial", counters)],
            ),
            patch("fleet.time", Clock(late)) as clock,
            patch.object(fleet.Workflow, "run", return_value=result),
        ):
            report = fleet.measure(options, None, KEYS)
            self.assertEqual(clock.naps, 2)
            return report

    def backlog(self, rate):
        options = SimpleNamespace(rate=rate, seconds=1, workers=1, proxy_metrics=None)
        with (
            patch("fleet.time", Clock()),
            patch("fleet.ThreadPoolExecutor") as executor,
            patch("fleet.prepare_workers"),
            patch("fleet.as_completed", side_effect=iter),
        ):
            # Hold both submitted jobs in the queue until the drain.
            jobs = [Mock(), Mock()]
            for job in jobs:
                job.done.return_value = False
                job.result.return_value = ("ok", [("step", 1)], 0, 3, 1)
            executor.return_value.__enter__.return_value.submit.side_effect = jobs
            return fleet.measure(options, None, KEYS)

    def test_unavailable_worker_aborts_before_the_clock(self):
        options = SimpleNamespace(rate=2, seconds=1, workers=2, proxy_metrics=None)
        with (
            patch("fleet.Barrier") as barrier,
            patch.object(fleet.Checkpoints, "start") as start,
            patch.object(fleet.Workflow, "run") as run,
            self.assertRaises(fleet.WorkerStartupError),
        ):
            barrier.return_value.wait.side_effect = fleet.BrokenBarrierError
            fleet.measure(options, None, KEYS)
        start.assert_not_called()
        run.assert_not_called()

    def test_queue_drops_fail_the_run(self):
        report = self.backlog(3)
        self.assertFalse(report["passed"])
        self.assertEqual(report["scheduled"], 3)
        self.assertEqual(report["failures"], {"queue_full": 1})
        self.assertEqual(report["first_miss"]["queue_full"]["pending"], 2)

    def test_invalid_certificate_stops_the_trial(self):
        endpoint = Mock()
        endpoint.exchange.side_effect = ssl.SSLCertVerificationError()
        options = SimpleNamespace(rate=2, seconds=1, workers=1, proxy_metrics=None)
        with (
            patch("fleet.time", Clock()),
            self.assertRaises(ssl.SSLCertVerificationError),
        ):
            fleet.measure(options, endpoint, KEYS)

    def test_workflow_timeout_does_not_credit_completed_steps(self):
        totals = fleet.Totals()
        with (
            patch("fleet.time", Clock()) as clock,
            patch("fleet.profile.workflow", return_value=1),
        ):
            clock.now = 16 * fleet.SECOND
            result = fleet.Workflow(None, KEYS, "run").run(0, 0)
            totals.record(0, result)
        report = totals.report()
        self.assertEqual(report["failures"], {"workflow_timeout": 1})
        self.assertEqual(report["failed_steps"], {"verification": 1})
        self.assertEqual(report[fleet.profile.UNIT], 0)

    def test_limited_fresh_storage(self):
        with self.assertRaisesRegex(ValueError, "at most 128"):
            self.backlog(258)

    def test_collection_time_counts_toward_the_deadline(self):
        options = SimpleNamespace(rate=2, seconds=1, workers=1, proxy_metrics=None)
        clock = Clock()
        job = Mock()

        def done():
            clock.now += 50_000_001
            return True

        job.done.side_effect = done
        job.result.return_value = ("ok", [("step", 1)], 0, 3, 1)
        with (
            patch("fleet.time", clock),
            patch("fleet.ThreadPoolExecutor") as pool,
            patch("fleet.prepare_workers"),
        ):
            pool.return_value.__enter__.return_value.submit.return_value = job
            report = fleet.measure(options, None, KEYS)
        self.assertFalse(report["passed"])
        miss = report["first_miss"]["scheduler_late"]
        self.assertEqual(miss["wake_lag_ns"], 0)
        self.assertEqual(miss["collection_ns"], 50_000_001)
        self.assertEqual(miss["late_ns"], 50_000_001)

    def test_missing_or_extra_routes_fail(self):
        self.assertTrue(self.trial({"c": 2, "go": 2, "rust": 2})["passed"])
        for counts in ({"c": 0, "go": 3, "rust": 3}, {"c": 3, "go": 2, "rust": 2}):
            self.assertFalse(self.trial(counts)["passed"])

    def test_missed_arrival_stays_in_denominator(self):
        report = self.trial({"c": 1, "go": 1, "rust": 1}, 51_000_000)
        self.assertFalse(report["passed"])
        self.assertEqual((report["ok"], report["scheduled"]), (1, 2))
        self.assertEqual(report["failures"], {"scheduler_late": 1})
        self.assertEqual(report["arrival_delay_samples"], 2)
        self.assertEqual(report["arrival_delay_ms"]["max"], 51)
        miss = report["first_miss"]["scheduler_late"]
        self.assertEqual(miss["index"], 1)
        self.assertEqual(miss["wake_lag_ns"], 51_000_000)
        self.assertEqual(miss["collection_ns"], 0)
        self.assertEqual(report["wake_lag_ms"]["max"], 51)
        self.assertEqual(report["intervals"][0]["dropped"], 1)

    def test_rejections_and_unknown_outcomes_are_distinct(self):
        for reply, status in (
            (b"ERR NOROUTE\n", "no_route"),
            (b"ERR BUSY\n", "rejected"),
            (b"ERR FULL\n", "quota"),
            (b"ERR IO\n", "transport_or_io"),
            (TimeoutError(), "timeout"),
        ):
            endpoint = Mock()
            endpoint.exchange.side_effect = [reply]
            result = fleet.Workflow(endpoint, KEYS, "run").run(0, time.monotonic_ns())
            self.assertEqual(result[0], status)
            endpoint.exchange.assert_called_once()


class Publication(unittest.TestCase):
    def setUp(self):
        from hashlib import shake_256

        self.body = shake_256(b"run/19").digest(1048713)
        self.script = [
            b"OK PART 65535\n",
            b"ERR MISSING\n",
            b"ERR MISSING\n",
            b"OK PART 65535\n",
            b"OK DONE 1048713\n",
            b"ERR MISSING\n",
            b"ERR MISSING\n",
            b"OK DATA 1048713 1048576\n" + self.body[:1048576],
            b"OK DATA 1048713 137\n" + self.body[1048576:],
        ]

    def replay(self, script):
        endpoint = Mock()
        endpoint.exchange.side_effect = script
        result = fleet.Workflow(endpoint, KEYS, "run").run(19, time.monotonic_ns())
        return result, [c.args[0] for c in endpoint.exchange.call_args_list]

    def test_rotation_preserves_mix_without_fixing_tenant_sizes(self):
        from fleet_profile import size

        mix = [8199] * 16 + [131109] * 3 + [1048713]
        for tenants in (2, 17, 24, 10000):
            self.assertEqual(sorted(size(i * tenants, tenants) for i in range(20)), mix)
            self.assertEqual(sorted(size(i, tenants) for i in range(20, 40)), mix)

    def test_multipart_round_trip(self):
        result, packets = self.replay(self.script)
        self.assertEqual((result[0], result[-1]), ("ok", len(self.body)))
        digest = sha256(self.body).hexdigest().encode()
        self.assertEqual(packets[0].split()[2], digest)
        self.assertEqual(
            packets[0].partition(b"\n")[2] + packets[4].partition(b"\n")[2], self.body
        )
        self.assertEqual(packets[2], KEYS[0] + b" ABORT " + digest + b"\n")
        self.assertEqual(packets[5], KEYS[0] + b" STAT " + digest + b"\n")
        self.assertEqual(packets[6], KEYS[0] + b" GET " + digest + b" 0 1\n")
        self.assertEqual(
            packets[-1], KEYS[1] + b" GET " + digest + b" 1048576 1048576\n"
        )

    def test_integrity_failures(self):
        corrupted = self.script[-1][:-1] + bytes([self.script[-1][-1] ^ 1])
        for i, reply in (
            (1, b"OK DATA 1048713 1\nx"),
            (2, b"OK\n"),
            (3, b"OK PART 0\n"),
            (5, b"OK DONE 1048713\n"),
            (6, b"OK DATA 1048713 1\nx"),
            (8, self.script[-1][:-1]),
            (8, corrupted),
        ):
            with self.subTest(step=i):
                script = self.script.copy()
                script[i] = reply
                result, packets = self.replay(script)
                self.assertEqual((result[0], result[-1]), ("mismatch", 0))
                self.assertEqual(len(packets), i + 1)


if __name__ == "__main__":
    unittest.main()
