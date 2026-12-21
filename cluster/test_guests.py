"""The packet switch must drop only the requested directions."""

import socket
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

if __package__:
    from .guests import Fabric, clone_disk, disk_args, require_space
else:
    from guests import Fabric, clone_disk, disk_args, require_space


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
