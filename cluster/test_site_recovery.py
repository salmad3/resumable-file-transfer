"""A replayed archive needs an exact cut, retired source and valid receipts."""

import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).parent))

import site_recovery as site


class ReceiptLog(unittest.TestCase):
    def test_require_complete_receipts_bound_to_target(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "client"
            log = site.ClientJournal(path)
            log.append("point", "partial", {"ack": 1})
            with self.assertRaisesRegex(ValueError, "receipts"):
                log.read("point")
            log.append("point", "disconnected", {"ack": 2})
            self.assertEqual(log.read("point"), [{"ack": 1}, {"ack": 2}])
            with self.assertRaisesRegex(ValueError, "receipts"):
                log.read("stale")
            path.write_bytes(path.read_bytes().replace(b"2", b"1"))
            with self.assertRaisesRegex(ValueError, "journal"):
                log.read("point")
            path.unlink()
            with self.assertRaises(FileNotFoundError):
                log.read("point")


class RecoveryGates(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / "source"
        self.wal = self.root / "wal"
        self.wal.mkdir()
        self.segment = self.wal / "000000010000000000000006"
        self.segment.write_bytes(b"archived")
        self.target = Mock(lsn="0/6000090", hashes=site.inventory(self.wal))
        self.lab = Mock()
        self.checks = Mock()

    def recover(self):
        site.recover(
            self.lab,
            self.source,
            self.root / "base",
            self.target,
            self.wal,
            self.checks,
            Mock(),
            0,
        )

    def test_require_source_removal(self):
        self.source.mkdir()
        with self.assertRaisesRegex(RuntimeError, "source site"):
            self.recover()
        self.source.rmdir()
        self.source.symlink_to(self.root / "absent")
        with self.assertRaisesRegex(RuntimeError, "source site"):
            self.recover()

    def test_damage_targets_the_payload_across_page_headers(self):
        marker = b"site_01ab23cd45ef67ba89de01fa"
        for split in range(len(marker)):
            data = b"header" + marker[:split] + b"page" + marker[split:]
            offset = site.payload_offset(data, marker)
            self.assertTrue(data[offset:].startswith((marker[:14], marker[14:])))
        with self.assertRaisesRegex(ValueError, "payload missing"):
            site.payload_offset(b"padding", marker)

    def test_damaged_or_partial_segment(self):
        self.segment.write_bytes(b"archivEd")
        with self.assertRaisesRegex(ValueError, "archive inventory"):
            self.recover()
        self.segment.write_bytes(b"archived")
        self.segment.rename(self.segment.with_suffix(".partial"))
        with self.assertRaisesRegex(ValueError, "archive inventory"):
            self.recover()

    @patch.object(site, "load_copy")
    def test_pg_ctl_can_return_before_replay_fails(self, load):
        self.target.gap = self.segment.name

        def attempt(message):
            # A successful pg_ctl exit alone proves nothing about replay.
            load.side_effect = lambda node, *args, **kwargs: node.log.write_text(
                message
            )
            with redirect_stderr(StringIO()):
                site.reject_damage(
                    self.root,
                    self.root / "base",
                    self.target,
                    self.wal,
                    fault="missing",
                )

        attempt("FATAL: recovery ended before configured recovery target was reached")
        with self.assertRaisesRegex(AssertionError, "unexpected missing WAL outcome"):
            attempt("FATAL: invalid configuration")

    @patch.object(site, "load_copy")
    def test_wrong_replay_position(self, load):
        self.lab.a.query.side_effect = ["paused", "0/6000080"]
        with self.assertRaisesRegex(RuntimeError, "log position"):
            self.recover()
        load.assert_called_once()
        self.checks.inventory.assert_not_called()
        self.lab.route.assert_not_called()

    @patch.object(site, "load_copy")
    def test_source_reappears_before_resume(self, load):
        self.lab.a.query.side_effect = ["paused", self.target.lsn]
        self.checks.inventory.side_effect = lambda node, late: self.source.mkdir()
        with self.assertRaisesRegex(RuntimeError, "source site"):
            self.recover()
        load.assert_called_once()
        self.assertEqual(self.lab.a.query.call_count, 2)
        self.lab.route.assert_not_called()


class FileReceipts(unittest.TestCase):
    def test_check_staged_bytes_under_original_tenant(self):
        from site_receipts import row

        checks = site.SiteChecks()
        writer = Mock()
        lines = [
            row(b"", b""),
            row(checks.cancelled, checks.cancelled[:4], "beta"),
            row(checks.published, checks.published),
            row(checks.cancelled, checks.cancelled[:4]),
            row(checks.staged, checks.prefix),
        ]
        writer.query.return_value = "\n".join(lines)
        checks.inventory(writer, late=False)
        writer.query.return_value = "\n".join([lines[0], *lines[2:]])
        with self.assertRaisesRegex(ValueError, "client receipts"):
            checks.inventory(writer, late=False)
        for wrong in (
            lines[-1].replace("alpha", "beta"),
            row(checks.staged, checks.prefix[:-1] + b"x"),
            lines[-1][:-1] + "f",
            lines[0],
        ):
            writer.query.return_value = "\n".join([*lines[:-1], wrong])
            with self.assertRaisesRegex(ValueError, "client receipts"):
                checks.inventory(writer, late=False)

    def test_cross_tenant_abort_receipt(self):
        from site_receipts import key

        checks = site.SiteChecks()
        publish = {
            "operation": "publish",
            "tenant": "alpha",
            "digest": key(checks.late),
            "bytes": len(checks.late),
        }
        abort = {
            "operation": "abort",
            "tenant": "alpha",
            "digest": key(checks.cancelled),
            "bytes": 4,
        }
        checks.validate([publish, abort])
        for key_, value in (
            ("tenant", "beta"),
            ("bytes", 3),
            ("digest", key(checks.staged)),
        ):
            with self.assertRaisesRegex(ValueError, "file receipts"):
                checks.validate([publish, {**abort, key_: value}])
