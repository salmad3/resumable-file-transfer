"""Run the offline integrity check against real, disposable server data."""

import os
import subprocess
import sys
import unittest
from pathlib import Path

from support import NEIGHBOR, Server
from test_storage import CHUNK, digest, put

CHECK = Path(__file__).resolve().parents[1] / "tools" / "check_store.py"


class CheckStore(unittest.TestCase):
    def scan(self, root, expected=0):
        result = subprocess.run(
            [sys.executable, CHECK, root],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, expected, result)
        return result

    def test_excludes_live_server(self):
        with Server() as s:
            self.assertIn("store in use", self.scan(s.root, 2).stderr)
            self.assertEqual(put(s, b""), b"OK DONE 0\n")
            s.stop()
            self.assertIn("verified=1", self.scan(s.root).stdout)
            s.start()
            self.assertEqual(s.request(f"STAT {digest(b'')}"), b"OK DONE 0\n")

    def test_hashes_published_bytes_and_preserves_interrupted_uploads(self):
        data = b"a" * CHUNK + b"b"
        with Server() as s:
            self.assertEqual(put(s, data, end=CHUNK), b"OK PART 1048576\n")
            self.assertEqual(put(s, data, start=CHUNK), b"OK DONE 1048577\n")
            self.assertEqual(put(s, data, end=3, token=NEIGHBOR), b"OK PART 3\n")
            s.stop()
            blob = s.root / "alpha" / f"{digest(data)}.blob"
            twin = blob.with_suffix(".part")
            os.link(blob, twin)
            stage = s.root / "beta" / twin.name
            result = self.scan(s.root)
            self.assertEqual(
                result.stdout, "verified=1 staged=1 pending_cleanup=1 errors=0\n"
            )
            self.assertTrue(twin.samefile(blob))
            self.assertEqual(stage.read_bytes(), data[:3])
            # Keep both the filename and size, change one byte past the first block.
            with blob.open("r+b") as stream:
                stream.seek(CHUNK)
                stream.write(b"c")
            result = self.scan(s.root, 1)
            self.assertIn("SHA-256 mismatch", result.stderr)
            self.assertIn(blob.name, result.stderr)
            self.assertIn("verified=0", result.stdout)
            self.assertTrue(twin.samefile(blob))
            self.assertEqual(blob.read_bytes(), data[:-1] + b"c")

    def test_reports_invalid_names_and_links_without_following_them(self):
        with Server() as s:
            self.assertEqual(put(s, b"ok"), b"OK DONE 2\n")
            s.stop()
            alpha = s.root / "alpha"
            blob = alpha / f"{digest(b'ok')}.blob"
            (s.root / "alias").symlink_to(alpha, target_is_directory=True)
            (alpha / "other").touch(mode=0o600)
            (alpha / f"{digest(b'a')}.blob").symlink_to(blob)
            self.assertEqual(
                self.scan(s.root, 1).stdout,
                "verified=1 staged=0 pending_cleanup=0 errors=3\n",
            )
            # A valid two-name publication must share a single inode.
            blob.with_suffix(".part").touch(mode=0o600)
            self.assertIn("must share one inode", self.scan(s.root, 1).stderr)
