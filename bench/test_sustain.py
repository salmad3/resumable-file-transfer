"""Check how late arrivals and missing backends affect a measurement."""

import io
import json
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from sustain import classify, main, summary
from traffic import CounterError, sessions


class ScheduledLoad(unittest.TestCase):
    def test_drop_counts_and_latency_have_different_denominators(self):
        outcomes = [
            ("ok", "read", 1_000_000, 3_000_000),
            ("errors", "write", 2_000_000, 9_000_000),
            "queue_full",
            "scheduler_late",
            "scheduler_late",
        ]
        report = summary(outcomes)
        self.assertEqual(report["attempted"], 5)
        self.assertEqual(report["sent"], 2)
        self.assertEqual(report["dropped"], 3)
        self.assertEqual(report["drop_reasons"], {"queue_full": 1, "scheduler_late": 2})
        self.assertEqual(report["operations"], {"read": 1, "write": 1})
        self.assertEqual(report["latency_ms"]["p99"], 9)
        self.assertEqual(report["ok_latency_ms"]["p99"], 3)
        self.assertIsNone(summary(["queue_full"])["latency_ms"])
        with self.assertRaises(RuntimeError):
            summary([None])

    def test_no_route_fails_even_with_a_permissive_reply_check(self):
        with patch("sustain.request", return_value=b"ERR NOROUTE\n") as request:
            outcome = classify(None, None, ("read", lambda _: True), 2**63)
        request.assert_called_once()
        report = summary([(outcome, "read", 0, 10)])
        self.assertEqual(report["no_route"], 1)
        self.assertEqual(report["ok"], 0)
        self.assertNotEqual(report["ok"], report["attempted"])

    def test_final_exporter_failure_keeps_the_failed_report(self):
        args = [
            "sustain",
            "--proxy-metrics",
            "9111",
            "--port",
            "9100",
            "--accounts",
            "unused",
            "--seconds",
            "1",
            "--rate",
            "1",
        ]
        counts = {"ok": 1, "sent": 1, "attempted": 1}
        with (
            patch("sys.argv", args),
            patch("sustain.credentials"),
            patch("sustain.workload"),
            patch("sustain.measure", return_value=counts),
            patch(
                "sustain.session_snapshot",
                side_effect=[("example", {}), CounterError("missing_refusal")],
            ),
            redirect_stdout(io.StringIO()) as output,
        ):
            self.assertEqual(main(), 1)
        report = json.loads(output.getvalue())
        self.assertEqual(report["metrics_error"], "final_missing_refusal")
        self.assertEqual(report["ok"], 1)
        self.assertNotIn("routed_sessions", report)

    def test_a_missing_counter_cannot_stand_in_for_zero_traffic(self):
        lines = [
            f'haproxy_server_sessions_total{{proxy="lab",server="{lang}"}} {i}'
            for i, lang in enumerate(("c", "rust", "go"))
        ]
        with patch("traffic.scrape", return_value=(200, "\n".join(lines[:2]))):
            with self.assertRaises(RuntimeError):
                sessions(1234)
        with patch("traffic.scrape", return_value=(200, "\n".join(lines))):
            self.assertEqual(sessions(1234), {"c": 0, "go": 2, "rust": 1})
