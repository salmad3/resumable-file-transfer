"""Check how late arrivals and missing backends affect a measurement."""

import unittest
from unittest.mock import patch

from sustain import summary
from traffic import sessions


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
