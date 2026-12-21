"""Exercise the workload gate with local samples and no live services."""

import json
import tempfile
import unittest
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

from observations import (
    LANGUAGES,
    LAST_SUCCESS,
    PREFIX,
    RESULTS,
    healthy,
    observe,
    probes,
    record,
    unique,
)

UP = dict.fromkeys(LANGUAGES, 1)
READY = {
    "probe_start_delay_seconds": 0.001,
    "probe_late_replies_total": 1,
    "backend_ready": 1,
    "probe_duration_seconds": 0.02,
    LAST_SUCCESS: 100,
    "success": 20,
    "timeout": 3,
    "reply": 2,
    "transport": 0,
}
STANDBY = {
    "state": "streaming",
    "sync": "sync",
    "sent": "1/10",
    "flush": "1/0",
    "replay": "0/FFFFFFF0",
    "lag_bytes": 32,
}
DB = {
    "db_time": 100.1,
    "sessions": 21,
    "waiting": 1,
    "oldest_waiting_query_ms": 3.2,
    "replicas": [STANDBY],
}


def monitor():
    lines = []
    for lang in LANGUAGES:
        for key, value in READY.items():
            labels = f'backend="{lang}"'
            if key in RESULTS:
                labels += f',result="{key}"'
                key = "probes_total"
            lines.append(f"{PREFIX}_{key}{{{labels}}} {value}\n")
    return "".join(lines)


class Samples(unittest.TestCase):
    def test_dedicated_monitor(self):
        body = monitor()
        with patch("observations.scrape", return_value=(200, body)):
            self.assertEqual(probes(0), dict.fromkeys(LANGUAGES, READY))
        for invalid in (
            body + body.splitlines()[0],
            body.replace(PREFIX, "other"),
            body.replace("probes_total", "backend_ready"),
            body.replace('"success"', '"unexpected"'),
            body.replace(" 0.02", " NaN"),
        ):
            with (
                self.subTest(invalid=invalid[:50]),
                patch("observations.scrape", return_value=(200, invalid)),
                self.assertRaises(ValueError),
            ):
                probes(0)

    def test_probe_history_starts_after_faults(self):
        baseline = dict.fromkeys(LANGUAGES, READY)
        self.assertTrue(healthy("probes", baseline, 101, baseline))
        for change in (
            {"timeout": 4},
            {"reply": 0},
            {"success": 19},
            {"probe_late_replies_total": 2},
            {LAST_SUCCESS: 102},
            {"probe_duration_seconds": 1.01},
        ):
            current = {**baseline, "go": READY | change}
            self.assertFalse(healthy("probes", current, 101, baseline))
        self.assertFalse(healthy("probes", baseline, 102.5))
        for change in (
            {"timeout": 1.2},
            {"backend_ready": 2},
            {"probe_start_delay_seconds": -0.1},
            {"success": float("inf")},
        ):
            with self.assertRaises(ValueError):
                healthy("probes", {**baseline, "rust": READY | change}, 101)

    def test_wal_and_wait_accounting(self):
        self.assertTrue(healthy("replication", DB, 101))
        self.assertFalse(healthy("replication", DB, 101, DB))
        older = DB | {
            "db_time": 101,
            "replicas": [STANDBY | {"sent": "1/F", "lag_bytes": 31}],
        }
        self.assertFalse(healthy("replication", older, 101, DB))
        for change in ({"lag_bytes": 33}, {"flush": "1/11"}, {"replay": None}):
            state = DB | {"replicas": [STANDBY | change]}
            self.assertFalse(healthy("replication", state, 101))
        for sample in (
            {},
            DB | {"waiting": 22},
            DB | {"waiting": 0},
            DB | {"sessions": True},
        ):
            with self.assertRaises(ValueError):
                healthy("replication", sample, 101)
        with self.assertRaises(ValueError):
            json.loads('{"sessions": 1, "sessions": 2}', object_pairs_hook=unique)

    def test_record_keeps_unhealthy_samples(self):
        done = Event()
        done.set()
        for source, value in (
            ("routes", UP | {"go": 0}),
            ("routes", UP | {"go": 2}),
            ("replication", DB | {"replicas": []}),
            ("replication", DB | {"replicas": [STANDBY, STANDBY]}),
            ("replication", DB | {"replicas": [STANDBY | {"sync": "async"}]}),
        ):
            with self.subTest(source=source), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "sample"
                result = record(path, lambda value=value: value, done, source)
                self.assertEqual(result["errors"], 1)
                row = json.loads(path.read_text())
                self.assertEqual(row["error"], "Unhealthy")
                self.assertEqual(row["value"], value)

    def test_final_read_catches_recovered_probe(self):
        app = SimpleNamespace(metrics=0, traffic=1)
        clock = iter(range(100, 200))
        writer = SimpleNamespace(
            query=lambda sql: json.dumps(DB | {"db_time": next(clock)})
        )
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("observations.scrape", return_value=(200, monitor())) as scrape,
            patch("observations.metric", return_value=UP),
            patch("observations.time.time", return_value=101),
        ):
            with observe(Path(tmp), writer, app) as summary:
                self.assertTrue(scrape.called)
                scrape.return_value = (
                    200,
                    monitor().replace('result="timeout"} 3', 'result="timeout"} 4'),
                )
            self.assertEqual(summary["replication"]["errors"], 0)
            self.assertGreaterEqual(summary["probes"]["samples"], 2)
            self.assertEqual(summary["probes"]["errors"], 1)
            row = json.loads((Path(tmp) / "probes.jsonl").read_text().splitlines()[-1])
            self.assertEqual(row["value"]["go"]["timeout"], 4)

    def test_observers_fail_independently(self):
        app = SimpleNamespace(metrics=0, traffic=1)
        writer = SimpleNamespace(query=lambda sql: '{"db_time": NaN}')
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("observations.scrape", return_value=(200, monitor())),
            patch("observations.metric", return_value=UP),
            patch("observations.time.time", return_value=103),
        ):
            with observe(Path(tmp), writer, app) as summary:
                pass
            self.assertEqual(summary["routes"]["errors"], 0)
            for name in ("replication", "probes"):
                self.assertGreaterEqual(summary[name]["samples"], 2)
                self.assertEqual(summary[name]["errors"], summary[name]["samples"])
            row = json.loads((Path(tmp) / "probes.jsonl").read_text().splitlines()[-1])
            self.assertEqual(row["value"]["c"], READY)
            self.assertNotIn("NaN", (Path(tmp) / "replication.jsonl").read_text())
