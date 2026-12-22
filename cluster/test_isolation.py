"""Verify storage and dispatch evidence without starting a VM."""

import shlex
import signal
import subprocess
import sys
import tempfile
import threading
import traceback
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench"))

from fence import Refused
from guest_restore import BackupError, base_backup, capture
from hosts import DATA, Node, backup_failure, backup_log_offset
from partition import exercise, isolated, storage_deltas, storage_snapshot
from restore import online_backup
from restore_checks import Checks, UnconfirmedWrite


def node(name="b", data=DATA):
    guest = SimpleNamespace(
        id="test",
        ip="10.91.0.12",
        proc=object(),
        run=Mock(return_value="0"),
        wal_root="/mnt/drill-wal",
        raw_disk=True,
        commit_delay_us=8000,
        reference=False,
    )
    return Node(guest, name, data)


class Isolation(unittest.TestCase):
    def test_failed_write_stops_only_the_native_backup_group(self):
        app = Mock()
        app.request.return_value = b"ERR IO\n"
        with (
            patch("restore.identity", return_value=("1", 1)),
            patch("restore.streaming", return_value=True),
            patch("restore.subprocess.Popen") as spawn,
            patch("restore.os.killpg") as stop,
        ):
            backup = spawn.return_value.__enter__.return_value
            backup.pid = 123
            backup.poll.return_value = None
            with self.assertRaisesRegex(
                AssertionError, "backend I/O.*running at cleanup"
            ):
                online_backup(app, Path("unused"), Checks())
        self.assertTrue(spawn.call_args.kwargs["start_new_session"])
        self.assertIn("--status-interval=1", spawn.call_args.args[0])
        stop.assert_called_once_with(123, signal.SIGKILL)
        app.request.assert_called_once()

    def test_native_backup_exit_is_distinct_from_cleanup(self):
        app = Mock()
        app.request.return_value = b""
        with (
            patch("restore.identity", return_value=("1", 1)),
            patch("restore.streaming", return_value=True),
            patch("restore.subprocess.Popen") as spawn,
            patch("restore.os.killpg") as stop,
        ):
            backup = spawn.return_value.__enter__.return_value
            backup.poll.side_effect = [None, 1, 1]
            with self.assertRaisesRegex(AssertionError, "empty reply.*exited 1"):
                online_backup(app, Path("unused"), Checks())
        stop.assert_not_called()
        app.request.assert_called_once()

    def test_restore_write_failure_is_redacted_and_never_retried(self):
        for reply, reason in [
            (b"", "empty reply"),
            (b"ERR IO\n", "backend I/O"),
            (b"ERR BUSY\n", "busy"),
            (b"ERR NOROUTE\n", "no route"),
            (b"OK private\n", "unexpected reply"),
        ]:
            with self.subTest(reason=reason):
                app = Mock()
                app.request.return_value = reply
                with self.assertRaises(AssertionError) as caught:
                    Checks().during(app)
                self.assertEqual(
                    str(caught.exception), f"concurrent write unconfirmed ({reason})"
                )
                app.request.assert_called_once()

    def test_backup_diagnostic_does_not_echo_credentials(self):
        self.assertEqual(
            backup_failure("Connection refused: private"), "connection refused"
        )
        self.assertEqual(backup_failure("private"), "unclassified error")
        self.assertEqual(backup_failure(None), "unclassified error")
        self.assertEqual(
            backup_failure(
                "unexpected termination of replication stream: requested WAL segment private"
            ),
            "requested wal segment",
        )
        for message in (
            "could not read COPY data: server closed the connection",
            "COPY stream ended before last file was finished",
        ):
            self.assertEqual(backup_failure(message), "COPY stream interrupted")
        self.assertEqual(
            backup_failure(
                "backup failed: FATAL:  terminating connection due to administrator command"
            ),
            "connection terminated by administrator",
        )

    def test_timeout_requires_a_matching_sender_log(self):
        source = node()
        slot = 'pg_basebackup: created temporary replication slot "pg_basebackup_123"'
        message = (
            "pg_basebackup: error: could not receive data from WAL stream: private"
        )
        stderr = f"{slot}\n{message}".encode() + b"\xff"

        with tempfile.TemporaryDirectory() as path:
            log = Path(path, "data.log")

            def probe(command, timeout=5):
                return subprocess.check_output(
                    ["sh", "-ceu", command],
                    env={"PGDATA": str(log.with_suffix(""))},
                    text=True,
                    timeout=timeout,
                ).strip()

            source.run = probe
            prior = (
                "[123] LOG:  terminating walsender process due to replication timeout\n"
            )
            log.write_text(prior)
            offset = backup_log_offset(source)
            self.assertEqual(offset, len(prior))
            self.assertEqual(
                backup_failure(stderr, source, offset), "WAL stream interrupted"
            )
            for pid, reason in (
                (1123, "WAL stream interrupted"),
                (123, "WAL sender replication timeout"),
            ):
                log.write_text(prior + prior.replace("123", str(pid)))
                self.assertEqual(backup_failure(stderr, source, offset), reason)
                mixed = stderr + b"\npg_basebackup: error: could not read COPY data"
                self.assertEqual(backup_failure(mixed, source, offset), reason)
            admin = (
                stderr + b" FATAL: terminating connection due to administrator command"
            )
            self.assertEqual(
                backup_failure(admin, source, offset),
                "connection terminated by administrator",
            )

        source.run = Mock(side_effect=subprocess.TimeoutExpired(["private"], 10))
        self.assertEqual(backup_failure(stderr, source, 0), "WAL stream interrupted")
        source.run.assert_called_once()
        self.assertEqual(source.run.call_args.kwargs["timeout"], 2)
        source.run.reset_mock()
        self.assertEqual(backup_failure(stderr, source), "WAL stream interrupted")
        for invalid in (
            "",
            slot.replace("123", "123; echo private"),
            f"{slot}\n{slot}",
        ):
            self.assertEqual(
                backup_failure(f"{invalid}\n{message}", source, 0),
                "WAL stream interrupted",
            )
        source.run.assert_not_called()
        source.run = Mock(return_value="0; echo private")
        self.assertIsNone(backup_log_offset(source))

    def test_concurrent_write_and_backup_failure_are_both_reported(self):
        for failure, label in (
            (subprocess.TimeoutExpired(["private"], 300), "timed out"),
            (OSError("private"), "transport error"),
            (Refused("private"), "identity check failed"),
            (UnicodeError("private"), "text conversion failed"),
        ):
            with self.subTest(label=label):
                self.check_concurrent_failure(failure, label)

    def test_concurrent_write_category_survives_a_second_failure(self):
        self.check_concurrent_failure(
            subprocess.TimeoutExpired(["private"], 300),
            "timed out",
            UnconfirmedWrite("concurrent", b"ERR IO\n"),
            "concurrent write unconfirmed (backend I/O)",
        )

    def check_concurrent_failure(
        self, failure, label, error=None, message="concurrent write failed"
    ):
        source, store, checks = node(), Mock(), Mock()
        source.query = Mock(return_value="10000")
        # An unavailable source log must not prevent the backup attempt.
        source.run = Mock(side_effect=subprocess.TimeoutExpired(["private"], 2))
        release = threading.Event()

        def write(app):
            release.set()
            raise error or ValueError("private")

        def run(command, *args, **kwargs):
            if "pg_basebackup" in command:
                self.assertTrue(release.wait(timeout=5))
                raise failure

        checks.during.side_effect = write
        store.run.side_effect = run
        with (
            patch("guest_restore.identity", return_value=("1", 2)),
            patch("guest_restore.streaming", return_value=True),
            patch("guest_restore.verify") as verify,
            self.assertRaises(BackupError) as caught,
        ):
            capture(source, store, "private", Mock(), checks)
        self.assertEqual(str(caught.exception), f"{message} and guest backup {label}")
        self.assertEqual(store.run.call_count, 2)
        checks.during.assert_called_once()
        verify.assert_not_called()
        self.assertNotIn(
            "private", "".join(traceback.format_exception(caught.exception))
        )

    def test_failed_startup_probe_preserves_the_worker_error(self):
        source = node()
        source.query = Mock(return_value="10000")
        source.run = Mock(return_value="0")
        checks = Mock()
        with (
            patch("guest_restore.identity", return_value=("1", 2)),
            patch("guest_restore.ThreadPoolExecutor") as pool,
            patch("guest_restore.streaming", side_effect=OSError("private")),
            patch("guest_restore.verify") as verify,
            self.assertRaisesRegex(
                BackupError, "backup startup failed and guest backup timed out"
            ) as caught,
        ):
            backup = pool.return_value.__enter__.return_value.submit.return_value
            backup.done.return_value = False
            backup.result.side_effect = BackupError("guest backup timed out")
            capture(source, Mock(), "private", Mock(), checks)
        backup.result.assert_called_once()
        checks.during.assert_not_called()
        verify.assert_not_called()
        self.assertNotIn(
            "private", "".join(traceback.format_exception(caught.exception))
        )

    def test_worker_failure_wins_over_disappearing_progress(self):
        for error in (None, subprocess.TimeoutExpired(["private"], 10)):
            with self.subTest(probe_failed=error is not None):
                self.check_worker_failure(error)

    def check_worker_failure(self, error):
        source = node()
        source.query = Mock(return_value="900000000")
        source.run = Mock(side_effect=["42", "yes"])
        store, checks = Mock(), Mock()
        release = threading.Event()

        def run(command, *args, **kwargs):
            if "pg_basebackup" in command:
                self.assertTrue(release.wait(timeout=5))
                raise subprocess.CalledProcessError(
                    1,
                    ["private"],
                    stderr=(
                        b'pg_basebackup: created temporary replication slot "pg_basebackup_123"\n'
                        b"could not send feedback packet: private"
                    ),
                )

        def progress(writer):
            if checks.during.called:
                release.set()
                if error:
                    raise error
                return False
            return True

        store.run.side_effect = run
        with (
            patch("guest_restore.identity", return_value=("1", 2)),
            patch("guest_restore.streaming", side_effect=progress),
            patch("guest_restore.verify") as verify,
            self.assertRaisesRegex(
                BackupError, "WAL sender replication timeout"
            ) as caught,
        ):
            capture(source, store, "private", Mock(), checks)

        self.assertIn("tail -c +43 ", source.run.call_args.args[0])
        checks.during.assert_called_once()
        verify.assert_not_called()
        self.assertEqual(store.run.call_count, 2)
        self.assertNotIn(
            "private", "".join(traceback.format_exception(caught.exception))
        )

    def test_missing_overlap_still_fails_after_a_successful_backup(self):
        for finished, reason in (
            (True, "completed before the overlap check"),
            (False, "no longer streaming"),
        ):
            source = node()
            source.query = Mock(return_value="10000")
            with (
                patch("guest_restore.identity", return_value=("1", 2)),
                patch("guest_restore.ThreadPoolExecutor") as pool,
                patch("guest_restore.streaming", side_effect=[True, False]),
                patch("guest_restore.verify") as verify,
                self.assertRaisesRegex(RuntimeError, reason),
            ):
                worker = pool.return_value.__enter__.return_value
                backup = worker.submit.return_value
                backup.done.side_effect = [False, finished]
                capture(source, Mock(), "private", Mock(), Mock())
            backup.result.assert_called_once()
            verify.assert_not_called()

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
                with self.assertRaises(BackupError) as caught:
                    base_backup(store, node(), 64)
                self.assertEqual(str(caught.exception), expected)
                self.assertNotIn(
                    "private", "".join(traceback.format_exception(caught.exception))
                )
                store.run.assert_called_once()

    def test_guest_backup_keeps_rate_limit_and_manifest(self):
        for rate in (8, 64):
            store = Mock()
            base_backup(store, node(), rate)
            store.run.assert_called_once()
            command = store.run.call_args.args[0]
            self.assertIn(f"--max-rate={rate}M", command)
            self.assertIn("--manifest-checksums=SHA256", command)
            self.assertIn("-X stream --status-interval=1 --verbose", command)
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
        self.assertIn("-X stream --status-interval=1 --verbose", shell[-1])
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
