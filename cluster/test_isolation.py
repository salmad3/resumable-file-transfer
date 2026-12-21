"""Verify storage and dispatch evidence without starting a VM."""

import shlex
import subprocess
import sys
import traceback
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench"))

from guest_restore import base_backup
from hosts import DATA, Node, backup_failure
from partition import exercise, isolated, storage_deltas, storage_snapshot


def node(name="b", data=DATA):
    guest = SimpleNamespace(
        id="test",
        ip="10.91.0.12",
        proc=object(),
        wal_root="/mnt/drill-wal",
        raw_disk=True,
        commit_delay_us=8000,
        reference=False,
    )
    return Node(guest, name, data)


class Isolation(unittest.TestCase):
    def test_backup_diagnostic_does_not_echo_credentials(self):
        self.assertEqual(
            backup_failure("Connection refused: private"), "connection refused"
        )
        self.assertEqual(backup_failure("private"), "unclassified error")
        self.assertEqual(backup_failure(None), "unclassified error")

    def test_guest_backup_failure_is_bounded_and_fatal(self):
        for failure, expected in (
            (
                subprocess.CalledProcessError(
                    1, ["private"], stderr="No space left on device: private"
                ),
                "guest backup failed (exit 1, no space left on device)",
            ),
            (
                subprocess.CalledProcessError(255, ["private"], stderr="private"),
                "guest backup failed (exit 255, unclassified error)",
            ),
            (
                subprocess.TimeoutExpired(["private"], 300, stderr=b"private"),
                "guest backup timed out",
            ),
        ):
            with self.subTest(expected=expected):
                store = Mock()
                store.run.side_effect = failure
                with self.assertRaises(RuntimeError) as caught:
                    base_backup(store, "10.91.0.12", 64)
                self.assertEqual(str(caught.exception), expected)
                self.assertNotIn(
                    "private", "".join(traceback.format_exception(caught.exception))
                )
                store.run.assert_called_once()

    def test_guest_backup_keeps_rate_limit_and_manifest(self):
        for rate in (8, 64):
            store = Mock()
            base_backup(store, "10.91.0.12", rate)
            store.run.assert_called_once()
            command = store.run.call_args.args[0]
            self.assertIn(f"--max-rate={rate}M", command)
            self.assertIn("--manifest-checksums=SHA256", command)
            self.assertIn("-X stream", command)
            self.assertEqual(store.run.call_args.kwargs["timeout"], 300)

    def test_failed_seed_never_creates_standby_signal(self):
        replica = node("c")
        replica.guest.wal_buffers = "8MB"
        replica.guest.run = Mock(
            side_effect=["", subprocess.CalledProcessError(23, [])]
        )
        with self.assertRaisesRegex(RuntimeError, "seed failed"):
            replica.start(source=node(), password="test")

        # Run the exact guest shell fragment without sudo or a live database.
        cmd = shlex.split(replica.guest.run.call_args.args[0])
        shell = cmd[cmd.index("sh") :]
        shell[-1] = "pg_basebackup() { return 23; }; touch() { exit 91; }; " + shell[-1]
        run = subprocess.run(shell, env={"PGDATA": "/unused"}, timeout=5, check=False)
        self.assertEqual(run.returncode, 23)

    def test_seed_errors_hide_guest_connection_details(self):
        replica = node("c")
        replica.guest.wal_buffers = "8MB"
        for failure, message in (
            (subprocess.TimeoutExpired(["sensitive"], 300), "replica c seed timed out"),
            (
                subprocess.CalledProcessError(
                    1, ["sensitive"], stderr="Connection refused: sensitive"
                ),
                "replica c seed failed (connection refused)",
            ),
        ):
            replica.run = Mock(side_effect=["", failure])
            with self.assertRaises(RuntimeError) as error:
                replica.start(source=node(), password="test")
            self.assertEqual(str(error.exception), message)

    def test_paired_disk_budget_precedes_guest_boot(self):
        for separate, budget in [(False, 32), (True, 44)]:
            pair = Mock()
            pair.meet.side_effect = TimeoutError
            options = SimpleNamespace(separate_wal=separate, pair=pair)
            with (
                patch("partition.require_space") as check,
                self.assertRaises(TimeoutError),
            ):
                exercise(options, "/lab", None)
            check.assert_called_once_with("/lab", budget)
            pair.meet.assert_called_once_with("storage")

    def test_only_the_initial_streaming_replicas_use_the_new_disk(self):
        for name in ("b", "c"):
            self.assertEqual(node(name).wal_directory(), "/mnt/drill-wal/log")
            self.assertIsNone(node(name, DATA + "_restored").wal_directory())
        self.assertIsNone(node("a").wal_directory())
        self.assertIsNone(node("vault", DATA + "_archive").wal_directory())

    def test_raw_volumes_use_sparse_segments(self):
        b = node()
        self.assertFalse(b.initialize_segments())
        self.assertFalse(node("a").initialize_segments())
        self.assertFalse(node("c", DATA + "_restored").initialize_segments())
        b.guest.wal_root = None
        self.assertFalse(b.initialize_segments())
        b.guest.reference = True
        self.assertTrue(b.initialize_segments())
        b.guest.reference = False
        b.guest.raw_disk = False
        self.assertTrue(b.initialize_segments())

    def test_mount_and_postgres_location_must_agree(self):
        b = node()
        b.query = Mock(return_value="on|on|fdatasync|off|off|8000|0")
        b.run = Mock(side_effect=["/mnt/drill-wal/log", "12000", "/mnt/drill-wal/log"])
        b.guest.storage_stats = Mock(
            return_value={"root": {"disk": "vda"}, "wal": {"disk": "vdb"}}
        )
        self.assertEqual(storage_snapshot(b, True)["wal_sync_method"], "fdatasync")
        with self.assertRaises(RuntimeError):
            storage_snapshot(b, False)
        b.run.side_effect = None
        b.run.return_value = DATA + "/pg_wal"
        with self.assertRaises(RuntimeError):
            storage_snapshot(b, True)
        b.run.return_value = "/mnt/drill-wal/log"
        for unsafe in (
            "on|on|fdatasync|off|off|4000|0",
            "on|on|fdatasync|off|off|8000|1",
            "off|on|fdatasync|off|off|8000|0",
            "on|off|fdatasync|off|off|8000|0",
            "on|on|fdatasync|off|on|8000|0",
            "on|on|fdatasync|on|off|8000|0",
        ):
            b.query.return_value = unsafe
            with self.assertRaises(RuntimeError):
                storage_snapshot(b, True)

    def test_regressed_missing_or_idle_wal_device_fails_closed(self):
        start = dict(
            mount="/",
            device="vda1",
            disk="vda",
            fstype="ext4",
            writes=2,
            sectors_written=100,
            write_ms=20,
            flushes=0,
            flush_ms=0,
        )
        wal = start | dict(mount="/mnt/drill-wal", device="vdb", disk="vdb")
        sample = {"root": start, "wal": wal}
        end = wal | dict(writes=4, sectors_written=200, flushes=1)
        delta = storage_deltas(sample, sample | {"wal": end})
        self.assertEqual(delta["wal"]["sectors_written"], 100)
        failed = storage_deltas(sample, sample, require_activity=False)
        self.assertEqual(failed["wal"]["flushes"], 0)
        for changed in (
            None,
            wal,
            end | {"writes": 1},
            end | {"device": "vdc"},
            end | {"flushes": 0},
            end | {"sectors_written": 100},
            end | {"writes": 2},
        ):
            with self.assertRaises(RuntimeError):
                storage_deltas(sample, sample | {"wal": changed})

    def test_dispatch_isolation_requires_every_participant(self):
        dispatch = dict(
            scheduler=[2], workers=[0, 1], worker_count=16, checkpoint_writer=[0, 1]
        )
        self.assertTrue(isolated({"dispatch_affinity": dispatch}, 16, True))
        self.assertFalse(isolated({}, 16, True))
        for change in (
            dict(worker_count=15),
            dict(workers=[1]),
            dict(checkpoint_writer=None),
            dict(scheduler=[0, 1]),
        ):
            self.assertFalse(
                isolated({"dispatch_affinity": dispatch | change}, 16, True)
            )
