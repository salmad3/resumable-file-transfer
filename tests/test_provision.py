import hashlib
import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from tools.provision import provision


class Enrollment(unittest.TestCase):
    def test_private_even_under_permissive_umask(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp) / "lab"
            old = os.umask(0o022)
            try:
                provision(base, ["north/editor", "north/checker"])
            finally:
                os.umask(old)
            manifest = base / "accounts"
            key = base / "keys/north/editor.key"
            for file in (manifest, key):
                self.assertEqual(stat.S_IMODE(file.stat().st_mode), 0o600)
            digest = hashlib.sha256(key.read_bytes().strip()).hexdigest()
            self.assertEqual(
                manifest.read_text().splitlines()[0], f"{digest} north editor"
            )
            initial = key.read_bytes()
            with self.assertRaises(FileExistsError):
                provision(base, ["north/editor"])
            self.assertEqual(key.read_bytes(), initial)

    def test_incomplete_directory_is_removed(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp) / "lab"
            with self.assertRaises(ValueError):
                provision(base, ["../editor"])
            with patch("tools.provision.secrets.token_hex", side_effect=OSError):
                with self.assertRaises(OSError):
                    provision(base, ["north/editor"])
            self.assertFalse(base.exists())
