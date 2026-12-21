"""Check guest disk isolation and packet forwarding without booting QEMU."""

import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

if __package__:
    from .guests import (
        PREPARE_WAL,
        READ_STORAGE,
        WAL_BYTES,
        WAL_ROOT,
        Fabric,
        Guest,
        clone_disk,
        disk_args,
        require_space,
        storage_report,
    )
else:
    from guests import (
        PREPARE_WAL,
        READ_STORAGE,
        WAL_BYTES,
        WAL_ROOT,
        Fabric,
        Guest,
        clone_disk,
        disk_args,
        require_space,
        storage_report,
    )


def packet(octet):
    frame = bytes.fromhex("5254000000" + octet) + bytes(54)
    return len(frame).to_bytes(4, "big") + frame


class HostCapacity(unittest.TestCase):
    def test_disk_formats_keep_flushes_enabled(self):
        for name, fmt in (("guest.raw", "raw"), ("guest.qcow2", "qcow2")):
            args = " ".join(disk_args(Path(name)))
            self.assertIn("format=" + fmt, args)
            self.assertIn("file=" + name, args)
            self.assertNotIn("no-flush", args)
            self.assertNotIn("unsafe", args)

    @unittest.skipUnless(sys.platform == "darwin", "requires an APFS volume")
    def test_cloned_disk_is_private_and_exclusive(self):
        with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
            source = Path(tmp) / "template.raw"
            disk = Path(tmp) / "disk.raw"
            source.write_bytes(b"original")
            clone_disk(source, disk)
            self.assertEqual(disk.read_bytes(), source.read_bytes())
            disk.write_bytes(b"changed")
            self.assertEqual(source.read_bytes(), b"original")
            with self.assertRaises(FileExistsError):
                clone_disk(source, disk)
            self.assertEqual(disk.read_bytes(), b"changed")

    @patch("shutil.disk_usage")
    def test_small_volume_refused_before_boot(self, usage):
        usage.return_value.free = 16 << 30
        require_space("/tmp", 16)
        usage.return_value.free -= 1
        with self.assertRaisesRegex(OSError, "host volume"):
            require_space("/tmp", 16)


class WalStorage(unittest.TestCase):
    counters = " ".join(map(str, range(1, 18)))
    root = "/ vda1 vda ext4 rw,relatime " + counters
    wal = WAL_ROOT + " vdc vdc ext4 rw,nodev,nosuid,noexec " + counters

    def guest(self, name="b", raw=True):
        with patch.object(Path, "mkdir"):
            guest = Guest(Path("/lab"), name, 11, 1234)
        guest.raw_disk = raw
        return guest

    def test_only_opted_in_raw_replicas_get_a_second_disk(self):
        on = SimpleNamespace(separate_wal=True)
        with patch("os.open") as create, patch("os.fdopen") as stream:
            for name in ("a", "client"):
                self.assertEqual(self.guest(name).wal_args(on), [])
            self.assertEqual(self.guest(raw=False).wal_args(on), [])
            self.assertEqual(self.guest().wal_args(SimpleNamespace()), [])
            create.assert_not_called()
            for name in ("b", "c"):
                guest = self.guest(name)
                args = " ".join(guest.wal_args(on))
                create.assert_called_with(
                    guest.path / "wal.raw",
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                    0o600,
                )
                stream.return_value.__enter__.return_value.truncate.assert_called_with(
                    3 << 30
                )
                self.assertEqual(guest.wal_root, WAL_ROOT)
                self.assertIn("format=raw,cache=none,discard=ignore", args)
                self.assertIn("iothread=walio,serial=" + guest.wal_serial, args)
                self.assertNotIn("no-flush", args)

    def test_existing_disk_is_never_opened_for_writes(self):
        guest = self.guest()
        with (
            patch("os.open", side_effect=FileExistsError),
            self.assertRaises(FileExistsError),
        ):
            guest.wal_args(SimpleNamespace(separate_wal=True))
        self.assertIsNone(guest.wal_root)

    def test_counter_mapping_and_shared_root(self):
        guest = self.guest()
        with patch.object(guest, "run", return_value=self.root):
            stats = guest.storage_stats()
        self.assertIsNone(stats["wal"])
        self.assertEqual(stats["root"]["device"], "/dev/vda1")
        self.assertEqual(stats["root"]["disk"], "/dev/vda")
        stats = storage_report(self.root + "\n" + self.wal, True)
        self.assertEqual(stats["wal"]["disk"], "/dev/vdc")
        keys = ("writes", "sectors_written", "write_ms", "flushes", "flush_ms")
        self.assertEqual([stats["wal"][key] for key in keys], [5, 7, 8, 16, 17])

    def test_ext4_batching_must_match_the_requested_layout(self):
        guest = self.guest("c")
        guest.wal_root = WAL_ROOT
        normal = self.root + "\n" + self.wal
        immediate = self.root + "\n" + self.wal.replace("rw", "rw,max_batch_time=0")
        with patch.object(guest, "run", return_value=normal) as read:
            guest.storage_stats()
            guest.ext4_policy = "immediate"
            with self.assertRaises(RuntimeError):
                guest.storage_stats()
            read.return_value = immediate
            guest.storage_stats()
            guest.ext4_policy = "default"
            with self.assertRaises(RuntimeError):
                guest.storage_stats()

    def test_out_of_order_volumes_fail(self):
        with self.assertRaises(ValueError):
            storage_report(self.wal + "\n" + self.root, True)

    def test_missing_aliased_and_unsafe_wal_mounts_fail(self):
        for row in (
            "",
            self.wal.replace("vdc", "vda"),
            self.wal.replace("ext4", "tmpfs"),
            self.wal.replace("rw", "ro"),
            self.wal.replace("rw", "rw,discard"),
            self.wal.replace("rw", "rw,barrier=0"),
            self.wal.replace("rw", "rw,nobarrier"),
            self.wal.removesuffix(" 17"),
        ):
            with self.subTest(row=row), self.assertRaises(ValueError):
                storage_report(self.root + "\n" + row, True)

    def test_unverified_guest_cannot_provision_storage(self):
        guest = self.guest()
        guest.wal_root = WAL_ROOT
        with (
            patch.object(guest, "off", return_value=False),
            patch.object(guest, "run", side_effect=["", "", "wrong"]) as run,
            self.assertRaisesRegex(RuntimeError, "identity"),
        ):
            guest.wait()
        self.assertEqual(run.call_count, 3)

    def test_early_storage_failure_aborts_guest_boot(self):
        guest = self.guest()
        guest.wal_root = WAL_ROOT
        guest.reference = False
        guest.data_mtu = 9000
        links = '[{"address":"' + guest.mac + '","mtu":9000}]'
        results = ["", "", guest.id, guest.ip + "/24", links, "", "boot", OSError]
        with (
            patch.object(guest, "off", return_value=False),
            patch.object(guest, "run", side_effect=results) as run,
            self.assertRaises(OSError),
        ):
            guest.wait()
        run.assert_called_with(
            f"sudo -n sh -eu -s -- {guest.wal_serial} {WAL_BYTES} {WAL_ROOT} default",
            PREPARE_WAL,
            timeout=60,
        )

    def test_device_numbers_are_not_column_padded(self):
        # Padded MAJ:MIN values cannot resolve under /sys/dev/block.
        for script in (PREPARE_WAL, READ_STORAGE):
            lookups = [line for line in script.splitlines() if "MAJ:MIN" in line]
            self.assertTrue(lookups)
            for line in lookups:
                self.assertIn("findmnt -nro MAJ:MIN", line)

    def test_guest_scripts_parse_without_execution(self):
        for script in (PREPARE_WAL, READ_STORAGE):
            subprocess.run(["sh", "-n"], input=script, text=True, check=True)


class Forwarding(unittest.TestCase):
    def setUp(self):
        self.fabric = Fabric()
        self.addCleanup(self.fabric.close)
        self.peers = {}
        for index, name in enumerate("abc", 1):
            endpoint, peer = socket.socketpair()
            peer.settimeout(2)
            self.addCleanup(peer.close)
            self.fabric.attach(name, f"52:54:00:00:00:0{index}", endpoint)
            self.peers[name] = peer
        self.fabric.start()

    def test_unicast_cut_and_heal(self):
        a, b, c = self.peers.values()
        self.fabric.partition(("a", "b"))
        payload = packet("02") + packet("03")
        a.sendall(payload[:2])
        a.sendall(payload[2:])
        self.assertEqual(c.recv(64), packet("03"))
        self.assertEqual(self.fabric.counters(), {"a->b": 1})
        b.sendall(packet("01"))
        self.assertEqual(a.recv(64), packet("01"))
        self.fabric.partition()
        fresh = packet("02")[:-1] + b"!"
        a.sendall(fresh)
        self.assertEqual(b.recv(64), fresh)

    def test_fragmented_writes_preserve_large_frames_and_boundaries(self):
        a, b, _ = self.peers.values()
        frame = packet("02")[4:10] + bytes(8) + bytes(range(250)) * 36
        first = len(frame).to_bytes(4, "big") + frame
        a.sendall(first[:4096])
        a.sendall(first[4096:] + packet("02"))
        with b.makefile("rb") as stream:
            self.assertEqual(stream.read(len(first)), first)
            self.assertEqual(stream.read(64), packet("02"))
        self.assertEqual(self.fabric.counters(), {})

    def test_isolation_drops_broadcasts(self):
        a, b, c = self.peers.values()
        self.fabric.partition(("a", "b"), ("b", "a"))
        broadcast = packet("01")[:4] + b"\xff" * 6 + bytes(54)
        for peer in (a, b):
            peer.sendall(broadcast)
            self.assertEqual(c.recv(64), broadcast)
        self.assertEqual(self.fabric.counters(), {"a->b": 1, "b->a": 1})

    def test_unplanned_disconnect_aborts_observation(self):
        self.peers["c"].close()
        self.expect_failure()

    def test_slow_peer_cannot_block_the_relay_forever(self):
        self.fabric.links["b"][1].setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        self.peers["a"].settimeout(6)
        self.peers["a"].sendall(packet("02") * 512 + packet("03"))
        self.expect_failure()
        self.assertEqual(self.peers["c"].recv(64), packet("03"))

    def test_relay_failure_is_visible(self):
        self.peers["a"].sendall(b"\xff" * 4)
        self.expect_failure()

    def expect_failure(self):
        deadline = time.monotonic() + 4
        with self.assertRaisesRegex(RuntimeError, "fabric failed"):
            while time.monotonic() < deadline:
                self.fabric.counters()
                time.sleep(0.01)
