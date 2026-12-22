"""Exercise the workload gate with local samples and no live services."""

import json
import socket
import tempfile
import unittest
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from observations import (
    LANGUAGES,
    LAST_SUCCESS,
    NATIVE_COUNTS,
    PREFIX,
    RESULTS,
    STORAGE_COUNTS,
    STORAGE_TIMES,
    fixed_writer_sampler,
    healthy,
    observe,
    probes,
    read_sample,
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
LIVE = DB | {
    "wal_io_waiters": 2,
    "wal_lwlock_waiters": 3,
    "lock_waiters": 4,
    "replicas": [STANDBY | {"write": "1/8"}],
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

    def test_service_waits_and_write_position(self):
        self.assertTrue(healthy("replication", LIVE, 101))
        next_row = LIVE | {"db_time": 101, "wal_io_waiters": 0}
        self.assertTrue(healthy("replication", next_row, 102, LIVE))
        for before, after in ((DB, LIVE), (LIVE, DB)):
            with self.assertRaisesRegex(ValueError, "format changed"):
                healthy("replication", after, 102, before)
        for invalid in (
            LIVE | {"sessions": 9},
            LIVE | {"wal_io_waiters": True},
            LIVE | {"wal_lwlock_waiters": 0.5},
            LIVE | {"lock_waiters": -1},
            LIVE | {"replicas": [STANDBY]},
            DB | {"replicas": LIVE["replicas"]},
            DB | {"wal_io_waiters": 0},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                healthy("replication", invalid, 101)
        for write in (None, "0/FFFFFFFF", "1/11", "1/7"):
            current = next_row | {"replicas": [STANDBY | {"write": write}]}
            with self.subTest(write=write):
                self.assertFalse(healthy("replication", current, 102, LIVE))

    def test_live_sampler_rejects_legacy_records(self):
        app = SimpleNamespace(
            metrics=0,
            traffic=1,
            refusal=SimpleNamespace(poll=lambda: None),
            check_refusal=lambda: None,
        )
        writer = SimpleNamespace(query=lambda sql: json.dumps(DB))
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("observations.scrape", return_value=(200, monitor())),
            patch("observations.metric", return_value=UP),
            patch("observations.time.time", return_value=101),
        ):
            with observe(Path(tmp), writer, app) as summary:
                pass
            result = summary["replication"]
            self.assertGreaterEqual(result["samples"], 2)
            self.assertEqual(result["errors"], result["samples"])

    def test_timeout_fails_this_sample_then_opens_a_new_session(self):
        sessions = [MagicMock(), MagicMock()]
        first, second = [proc.__enter__.return_value for proc in sessions]
        first.poll.return_value = second.poll.return_value = None
        with (
            patch("observations.subprocess.Popen", side_effect=sessions) as spawn,
            patch("observations.stop") as stop,
            patch(
                "observations.read_sample", side_effect=[TimeoutError, b"ok"]
            ) as read,
            fixed_writer_sampler(SimpleNamespace(env={}), guest=False) as query,
        ):
            with self.assertRaises(TimeoutError):
                query("first")
            self.assertEqual(spawn.call_count, 1)
            stop.assert_called_once_with(first)
            self.assertEqual(query("next"), b"ok")
            read.assert_called_with(second.stdout, 2.5)
            self.assertEqual(query.reopens, 1)
        self.assertEqual(stop.call_count, 2)
        for session in sessions:
            session.__exit__.assert_called_once()

    def test_sampler_framing(self):
        for payload, error in (
            (b"{}", EOFError),
            (b"{}\n{}\n", ValueError),
            (b"x" * 8192, ValueError),
        ):
            with self.subTest(error=error):
                sender, reader = socket.socketpair()
                with sender, reader:
                    sender.sendall(payload)
                    sender.shutdown(socket.SHUT_WR)
                    with self.assertRaises(error):
                        read_sample(reader, 1)
        sender, reader = socket.socketpair()
        with sender, reader:
            sender.sendall(b'{"sessions":1}\n')
            self.assertEqual(json.loads(read_sample(reader, 1)), {"sessions": 1})
            with self.assertRaises(TimeoutError):
                read_sample(reader, 0.01)

    def test_storage_diagnostics(self):
        storage = dict.fromkeys(STORAGE_COUNTS, 0) | dict.fromkeys(STORAGE_TIMES, 0.2)
        first = DB | {"storage": storage}
        self.assertTrue(healthy("replication", first, 101))
        self.assertTrue(healthy("replication", first | {"db_time": 101}, 102, first))
        for invalid in (
            None,
            {},
            storage | {"wal_bytes": -1},
            storage | {"wal_write_ms": float("nan")},
            storage | {"wal_sync": True},
            storage | {"toast_dead_tuples": 0.5},
            storage | {"extra": 0},
        ):
            with self.assertRaises(ValueError):
                healthy("replication", DB | {"storage": invalid}, 101)
        for current, previous in ((DB, first), (first, DB)):
            with self.assertRaisesRegex(ValueError, "format changed"):
                healthy("replication", current, 101, previous)

    def test_native_storage_and_guest_formats_cannot_mix(self):
        local = DB | {"storage": dict.fromkeys(NATIVE_COUNTS, 10)}
        self.assertTrue(healthy("replication", local, 101))
        guest = DB | {"storage": dict.fromkeys(STORAGE_COUNTS | STORAGE_TIMES, 10)}
        with self.assertRaisesRegex(ValueError, "format changed"):
            healthy("replication", local, 102, guest)
        with self.assertRaisesRegex(ValueError, "regressed"):
            healthy(
                "replication",
                local | {"storage": dict.fromkeys(NATIVE_COUNTS, 0)},
                102,
                local,
            )

    def test_storage_counter_reset_and_vacuum(self):
        counters = dict.fromkeys(STORAGE_COUNTS | STORAGE_TIMES, 1)
        first = DB | {"storage": counters}
        next_row = DB | {"db_time": 101}
        for key in ("wal_bytes", "wal_sync_ms", "checkpoints_requested"):
            sample = next_row | {"storage": counters | {key: 0}}
            with self.assertRaisesRegex(ValueError, "regressed"):
                healthy("replication", sample, 102, first)
        sample = next_row | {"storage": counters | {"dead_tuples": 0}}
        self.assertTrue(healthy("replication", sample, 102, first))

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
        app = SimpleNamespace(
            metrics=0,
            traffic=1,
            refusal=SimpleNamespace(poll=lambda: None),
            check_refusal=lambda: None,
        )
        clock = iter(range(100, 200))
        writer = SimpleNamespace(
            query=lambda sql: json.dumps(LIVE | {"db_time": next(clock)})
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
        app = SimpleNamespace(
            metrics=0,
            traffic=1,
            refusal=SimpleNamespace(poll=lambda: None),
            check_refusal=lambda: None,
        )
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
