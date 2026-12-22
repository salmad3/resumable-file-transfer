"""Check a real local listener withdrawal and the accounting gates."""

import io
import json
import socket
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from pathlib import Path
from threading import Event
from unittest.mock import Mock, patch

from ingress import check_stalled_replies, verify_stalled_writes
from ingress_load import (
    LANGUAGES,
    PREFIX,
    Ingress,
    IngressBaselineError,
    ListenerRemoved,
    LocalTLS,
    Routing,
    fleet,
    reconcile,
    record_timeout,
    valid_timing,
)


class StalledWrites(unittest.TestCase):
    def test_stalled_write_acknowledgement_is_distinct_and_redacted(self):
        future = Mock()
        future.result.return_value = b"OK DONE 9\n"
        with self.assertRaises(AssertionError) as failure:
            check_stalled_replies([future])
        self.assertIn("('c', 'acknowledged'): 1", str(failure.exception))
        self.assertNotIn("OK ", str(failure.exception))
        self.assertNotIn("DONE", str(failure.exception))

    def test_all_stalled_replies_must_be_backend_errors(self):
        pending = [Mock() for _ in range(4)]
        pending[0].result.return_value = b""
        pending[1].result.return_value = b"ERR IO\n"
        pending[2].result.side_effect = OSError("private")
        pending[3].result.return_value = b"private"
        with self.assertRaises(AssertionError) as failure:
            check_stalled_replies(pending)
        message = str(failure.exception)
        self.assertIn("('c', 'empty_reply'): 1", message)
        self.assertIn("('rust', 'transport'): 1", message)
        self.assertIn("('c', 'unexpected'): 1", message)
        self.assertNotIn("private", message)
        self.assertNotIn("backend_io", message)
        for f in pending:
            f.result.assert_called_once()

    def test_one_failed_read_does_not_skip_other_tenants(self):
        app = Mock()
        expected = b"OK DONE 9\n"
        tokens = ["first", "second", "third"]
        app.request.side_effect = [expected, b"ERR MISSING\n", expected]
        with self.assertRaisesRegex(AssertionError, "'missing': 1"):
            verify_stalled_writes(app, tokens)
        self.assertEqual(
            [c.kwargs["token"] for c in app.request.call_args_list], tokens
        )

    def test_all_failed_checks_are_distinct_and_redacted(self):
        app = Mock()
        app.request.side_effect = [
            b"ERR MISSING\n",
            b"ERR NOROUTE\n",
            b"ERR IO\n",
            b"ERR BUSY\n",
            b"",
            OSError("private"),
            b"private",
        ]
        with self.assertRaises(AssertionError) as failure:
            verify_stalled_writes(app, [f"private{i}" for i in range(7)])
        self.assertEqual(app.request.call_count, 7)
        self.assertNotIn("private", str(failure.exception))
        for reason in (
            "missing",
            "no_route",
            "backend_io",
            "busy",
            "empty_reply",
            "transport",
            "unexpected",
        ):
            self.assertIn(f"'{reason}': 1", str(failure.exception))


class BaselineTimeout(unittest.TestCase):
    def test_replacement_baseline_is_distinct_from_initial_startup(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            record_timeout(path, IngressBaselineError("replacement"))
            self.assertEqual(
                json.loads((path / "failure.json").read_text()),
                {
                    "passed": False,
                    "timeout_stage": "observation_baseline",
                    "ingress": "replacement",
                },
            )


def reply():
    message = fleet.TimedReply(b"OK\n")
    message.phases = (1, 2, 3)
    return message


class Handoff(unittest.TestCase):
    def test_unlink_preserves_an_open_connection(self):
        with (
            tempfile.TemporaryDirectory(dir="/tmp") as tmp,
            socket.socket(socket.AF_UNIX) as listener,
        ):
            client = LocalTLS.__new__(LocalTLS)
            client.path = Path(tmp) / "test.sock"
            listener.bind(str(client.path))
            listener.listen(1)
            listener.settimeout(1)
            deadline = time.monotonic_ns() + fleet.SECOND
            with client._connect(deadline) as caller, listener.accept()[0] as peer:
                client.path.unlink()
                with self.assertRaises(ListenerRemoved):
                    client._connect(deadline)
                peer.sendall(b"1")
                self.assertEqual(caller.recv(1), b"1")

    def test_loss_mid_command_is_never_retried(self):
        primary, survivor = Mock(), Mock()
        route = Routing(primary, survivor)
        route.cut = time.monotonic()
        for error in (
            TimeoutError,
            ConnectionResetError,
            FileNotFoundError,
            BrokenPipeError,
        ):
            primary.exchange.side_effect = error
            with self.assertRaises(error):
                route.exchange(b"write", 10)
            self.assertEqual(route.pending[primary], 0)
        survivor.exchange.assert_not_called()

    def test_unexpected_missing_listener_is_a_failure(self):
        primary, survivor = Mock(), Mock()
        primary.exchange.side_effect = ListenerRemoved
        route = Routing(primary, survivor)
        with self.assertRaises(ListenerRemoved):
            route.exchange(b"write", 10)
        survivor.exchange.assert_not_called()

    def test_survivor_serves_while_the_original_drains(self):
        active, removed, release = Event(), Event(), Event()
        primary, survivor, replacement = Mock(), Mock(), Mock()

        def exchange(packet, deadline):
            if packet == b"old":
                active.set()
                self.assertTrue(release.wait(3))
                return reply()
            raise ListenerRemoved

        primary.exchange.side_effect = exchange
        primary.path.unlink.side_effect = removed.set
        survivor.exchange.return_value = reply()
        replacement.exchange.return_value = reply()
        route = Routing(primary, survivor)
        with ThreadPoolExecutor(2) as pool:
            old = pool.submit(route.exchange, b"old", 1)
            self.assertTrue(active.wait(1))
            cut = pool.submit(route.withdraw)
            try:
                self.assertTrue(removed.wait(1))
                result = route.exchange(b"new", 2)
                self.assertEqual(result, b"OK\n")
                self.assertEqual(result.phases[1:], (2, 3))
                self.assertGreater(result.phases[0], 1)
                survivor.exchange.assert_called_once_with(b"new", 2)
                self.assertFalse(cut.done())
                with self.assertRaises(RuntimeError):
                    route.rejoin(replacement)
            finally:
                release.set()
            self.assertEqual(old.result(timeout=2), b"OK\n")
            cut.result(timeout=2)
        route.rejoin(replacement)
        route.exchange(b"after", 3)
        replacement.exchange.assert_called_once_with(b"after", 3)
        self.assertEqual(route.misses, 1)
        self.assertEqual(
            route.replies, dict.fromkeys((primary, survivor, replacement), 1)
        )


class Accounting(unittest.TestCase):
    def setUp(self):
        self.phases = {
            label: {
                "passed": True,
                "exporter_port": port,
                "routed_sessions": dict.fromkeys(LANGUAGES, 8),
            }
            for port, label in enumerate(("primary", "survivor", "replacement"), 10000)
        }
        self.before = (PREFIX, dict.fromkeys(LANGUAGES, 4))
        self.after = (PREFIX, dict.fromkeys(LANGUAGES, 8))

    def report(self, *, passed=True, commands=72, timed=72):
        report = {"passed": passed, "commands": commands, "timed_replies": timed}
        reconcile(
            report,
            self.phases,
            (PREFIX, dict.fromkeys(LANGUAGES, 2)),
            self.before,
            self.after,
        )
        return report

    def test_all_ingresses(self):
        report = self.report()
        self.assertTrue(report["passed"])
        self.assertEqual(report["routed_sessions"], dict.fromkeys(LANGUAGES, 24))
        self.assertEqual(report["survivor_only_sessions"], dict.fromkeys(LANGUAGES, 4))

    def test_no_pass_after_drop_or_failed_scrape(self):
        self.assertFalse(self.report(passed=False)["passed"])
        self.assertFalse(self.report(commands=73)["passed"])
        self.assertFalse(self.report(timed=71)["passed"])
        self.phases["primary"]["passed"] = False
        self.assertFalse(self.report()["passed"])

    def test_replaced_or_undrained_proxy(self):
        gate = Ingress.__new__(Ingress)
        gate.app = Mock(traffic=9100)
        gate.app.proxy = gate.proxy = Mock()
        gate.client = Mock()
        gate.before = self.before
        gate.watch = Mock()
        gate.start = time.monotonic()
        routing = Mock(replies={gate.client: 9})
        with (
            patch("ingress_load.fleet.route_evidence"),
            patch("ingress_load.metric") as metric,
        ):
            metric.return_value = dict.fromkeys(LANGUAGES, 0)
            gate.proxy.poll.return_value = 0
            with self.assertRaisesRegex(RuntimeError, "original proxy"):
                gate.finish(routing)
            gate.proxy.poll.return_value = None
            metric.return_value["go"] = 1
            with self.assertRaisesRegex(RuntimeError, "drained proxy"):
                gate.finish(routing)

    def test_duplicate_exporters(self):
        self.phases["replacement"]["exporter_port"] = self.phases["primary"][
            "exporter_port"
        ]
        self.assertFalse(self.report()["metrics_verified"])

    def test_survivor_metric_error(self):
        self.phases["survivor"]["metrics_error"] = "counter_reset"
        self.assertFalse(self.report()["metrics_verified"])

    def test_sustained_window_and_event_order(self):
        events = Mock(misses=1, cut=20, detected=21, first_reply=22)
        self.assertTrue(valid_timing(events, 0, 100, 25, 65, 68))
        self.assertFalse(valid_timing(events, 0, 100, 36, 65, 68))
        self.assertFalse(valid_timing(events, 0, 100, 25, 65, 100))
        events.detected = 23
        self.assertFalse(valid_timing(events, 0, 100, 25, 65, 68))

    def test_middle_samples_must_come_from_same_proxy(self):
        self.after = ("another", self.after[1])
        self.assertFalse(self.report()["passed"])

    def test_idle_language_and_counter_reset(self):
        self.before[1]["c"] = 8
        self.assertFalse(self.report()["passed"])
        self.before[1]["c"] = 1
        self.assertFalse(self.report()["passed"])
        self.before[1]["c"] = 5
        self.after[1]["c"] = 11
        self.assertFalse(self.report()["passed"])


class Evidence(unittest.TestCase):
    def test_inventory_error_preserves_client_counts(self):
        import ingress_load

        lab = Mock()
        lab.a.query.return_value = "1/10"
        lab.b.query.side_effect = ["t", "1/10"]

        def run(_):
            report = {"passed": True, "ok": 600, "commands": 5100}
            ingress_load.audit_standby(lab, report, set())
            return report

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "audit"
            with (
                patch("ingress_load.run", side_effect=run),
                patch(
                    "ingress_load.population.inventory",
                    side_effect=AssertionError("private"),
                ),
                patch("ingress_load.os.umask"),
                patch("sys.argv", ["drill", "--evidence", str(path)]),
                redirect_stdout(io.StringIO()) as output,
            ):
                self.assertEqual(ingress_load.main(), 1)
            stored = json.loads((path / "result.json").read_text())
            self.assertEqual(stored, json.loads(output.getvalue()))
            self.assertNotIn("private", output.getvalue())
            report = stored["workload"]
            self.assertFalse(report["passed"])
            self.assertEqual(report["ok"], 600)
            self.assertEqual(report["standby"]["audit_error"], "AssertionError")
