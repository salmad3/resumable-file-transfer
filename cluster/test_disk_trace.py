"""Exercise disk and standby monitoring without starting a guest."""

import json
import subprocess
import tempfile
import unittest
from contextlib import ExitStack, nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from disk_trace import (
    FIELDS,
    command,
    complete_disks,
    decode,
    reader,
    standby_reader,
    trace_disks,
)


def snapshot():
    return {
        name: {"disk": disk, **dict.fromkeys(FIELDS, 0)}
        for name, disk in (("root", "/dev/vda"), ("wal", "/dev/vdb"))
    }


class DiskTrace(unittest.TestCase):
    def test_paths_and_counter_positions(self):
        first = snapshot()
        script = command(first)
        subprocess.run(["sh", "-n", "-c", script], check=True)
        self.assertIn("/sys/block/vda/stat", script)
        self.assertIn("/sys/block/vdb/stat", script)
        for key in ["/dev/vda", "/dev/vdb2", "/dev/vdb;"]:
            with self.assertRaises(ValueError):
                command(first | {"wal": {"disk": key}})
        a = b" ".join(str(i).encode() for i in range(17))
        b = b" ".join(str(i + 17).encode() for i in range(17))
        counters = decode(a + b"|" + b, first)
        self.assertEqual(
            counters["root"],
            dict(writes=4, sectors_written=6, write_ms=7, flushes=15, flush_ms=16),
        )
        self.assertEqual(counters["wal"]["flush_ms"], 33)
        for bad in [
            a,
            a + b"|1",
            a + b"|" + b + b"|",
            a + b"|" + b + b" bad",
            a + b"|" + a,
        ]:
            with self.assertRaises(ValueError):
                decode(bad, counters)

    def test_stale_disk_reply_cannot_fill_a_new_tick(self):
        node = Mock()
        node.guest.ssh.return_value = ["ssh"]
        counters = b" ".join([b"10"] * 17)
        with (
            ExitStack() as stack,
            patch(
                "disk_trace.subprocess.Popen",
                side_effect=[nullcontext(Mock()), nullcontext(Mock())],
            ) as spawn,
            patch("disk_trace.stop") as stop,
            patch(
                "disk_trace.read_sample",
                side_effect=[TimeoutError, counters + b"|" + counters + b"\n"],
            ),
        ):
            sample = reader(stack, node, snapshot())
            with self.assertRaises(TimeoutError):
                sample()
            stop.assert_called_once()
            self.assertEqual(sample()["wal"]["flushes"], 10)
            self.assertEqual(spawn.call_count, 2)
            stack.close()
            self.assertEqual(stop.call_count, 2)

    def test_standby_positions_advance_independently(self):
        row = {
            "status": "streaming",
            "written": "1/8",
            "flushed": "1/4",
            "replayed": "1/3",
            "receiver_wait": None,
            "startup_wait": None,
        }
        execute = Mock(return_value=json.dumps(row))
        with (
            ExitStack() as stack,
            patch("disk_trace.fixed_writer_sampler", return_value=nullcontext(execute)),
        ):
            sample = standby_reader(stack, Mock())
            self.assertEqual(sample(), row)
            for change in [
                {"status": "stopped"},
                {"written": "1/7"},
                {"flushed": "1/3"},
                {"replayed": "1/2"},
            ]:
                execute.return_value = json.dumps(row | change)
                with self.assertRaises(ValueError):
                    sample()
            other = row | {"replayed": "1/9"}
            execute.return_value = json.dumps(other)
            self.assertEqual(sample(), other)

    def test_traces_bracket_workload_and_keep_errors(self):
        nodes = [SimpleNamespace(name=name) for name in ("b", "c")]
        before = dict.fromkeys(("b", "c"), snapshot())

        def fail():
            raise EOFError

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("disk_trace.reader", return_value=snapshot),
            patch("disk_trace.standby_reader", return_value=fail),
        ):
            with trace_disks(Path(tmp), nodes, before) as report:
                for name in ("b", "c", "receiver"):
                    self.assertTrue((Path(tmp) / f"disk-{name}.jsonl").read_text())
            self.assertGreaterEqual(report["b"]["samples"], 2)
            self.assertEqual(
                report["receiver"]["errors"], report["receiver"]["samples"]
            )
            self.assertFalse(complete_disks(report, 1))

    def test_recorder_failure_keeps_other_results_and_workload_error(self):
        nodes = [SimpleNamespace(name=name) for name in ("b", "c")]
        before = dict.fromkeys(("b", "c"), snapshot())
        row = {"samples": 300, "max_gap_s": 1.0, "errors": 0}

        def record(path, read, done, *, baseline):
            baseline.wait()
            if not done.wait(2):
                raise TimeoutError("recorders were not stopped")
            if path.name == "disk-b.jsonl":
                raise OSError("disk recorder failed")
            return row

        for primary in (None, RuntimeError("workload failed")):
            with (
                self.subTest(primary=primary),
                patch("disk_trace.reader"),
                patch("disk_trace.standby_reader"),
                patch("disk_trace.record", record),
                self.assertRaises(RuntimeError if primary else OSError) as raised,
            ):
                with trace_disks(Path("."), nodes, before) as report:
                    if primary is not None:
                        raise primary
            if primary is not None:
                self.assertIs(raised.exception, primary)
            self.assertEqual(report, {"c": row, "receiver": row})
            self.assertFalse(complete_disks(report, 300))

    def test_all_three_series_must_cover_the_schedule(self):
        row = {"samples": 300, "max_gap_s": 1.0, "errors": 0}
        summary = dict.fromkeys(["b", "c", "receiver"], row)
        self.assertTrue(complete_disks(summary, 300))
        for target in summary:
            self.assertFalse(
                complete_disks({k: v for k, v in summary.items() if k != target}, 300)
            )
            for change in ({"errors": 1}, {"max_gap_s": 2.501}, {"samples": 298}):
                self.assertFalse(complete_disks(summary | {target: row | change}, 300))
