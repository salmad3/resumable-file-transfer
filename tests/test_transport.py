"""Public socket contract, independent of each service's valid commands."""

import socket
import subprocess
import time
import unittest
from contextlib import ExitStack

from support import ACCOUNTS, SERVER, TOKEN, Server, manifest_bytes


class Transport(unittest.TestCase):
    def test_no_credentials_in_diagnostics(self):
        with Server() as s:
            self.assertEqual(s.request("UNKNOWN", token="a" * 64), b"ERR AUTH\n")
            self.assertEqual(s.request("UNKNOWN"), b"ERR BAD\n")
        self.assertNotIn(TOKEN.encode(), s.log)
        self.assertNotIn(b"a" * 64, s.log)

    def test_strict_header(self):
        token = TOKEN.encode()
        with Server() as s:
            for line in (
                b"",
                b" ",
                token,
                token + b" ",
                token + b"  UNKNOWN",
                token + b" UNKNOWN\r",
                token + b" AB\x00CD",
                token + b" X\tY",
                token + b" \xff",
                token + b" " + b"A" * 448,
            ):
                with self.subTest(length=len(line)):
                    with socket.create_connection(("127.0.0.1", s.port), 2) as client:
                        client.sendall(line + b"\n")
                        with client.makefile("rb") as reader:
                            self.assertEqual(reader.readline(), b"ERR BAD\n")
            for invalid in ("0" * 63, "x" * 64, TOKEN + "0", "A" * 64):
                self.assertEqual(s.request("UNKNOWN", token=invalid), b"ERR AUTH\n")

    def test_manifest_permissions_and_grammar(self):
        with Server() as s:
            s.stop()
            valid = manifest_bytes(ACCOUNTS)
            for data, mode in (
                (valid, 0o644),
                (b"", 0o600),
                (valid + valid, 0o600),
                (valid[:-1], 0o600),
                (valid.replace(b"alpha", b"ALPHA"), 0o600),
                (valid.replace(b"alice", b"a/b"), 0o600),
                (valid.replace(b"bob", b"bob\x00"), 0o600),
                (valid.replace(b"alice", b"a" * 65), 0o600),
                (valid + b"\n", 0o600),
                (valid.replace(b"alice", b"a b"), 0o600),
            ):
                with self.subTest(size=len(data), mode=mode):
                    s.manifest.write_bytes(data)
                    s.manifest.chmod(mode)
                    cmd = [SERVER, "0", s.manifest, s.root, "4"]
                    proc = subprocess.run(
                        cmd, capture_output=True, timeout=4, check=False
                    )
                    self.assertGreater(proc.returncode, 0)
                    self.assertNotIn(b"READY", proc.stdout)
                    self.assertNotIn(valid[:64], proc.stderr)
            s.manifest.write_bytes(valid)
            link = s.manifest.with_suffix(".link")
            link.symlink_to(s.manifest)
            proc = subprocess.run(
                [SERVER, "0", link, s.root, "4"],
                capture_output=True,
                timeout=4,
                check=False,
            )
            self.assertGreater(proc.returncode, 0)

    def test_slow_headers_do_not_consume_workers(self):
        with Server() as s, ExitStack() as stack:
            for _ in range(48):
                client = stack.enter_context(
                    socket.create_connection(("127.0.0.1", s.port), 2)
                )
                client.sendall(b"1")
            with socket.create_connection(("127.0.0.1", s.port), 2) as client:
                for c in f"{TOKEN} UNKNOWN\n".encode():
                    client.sendall(bytes([c]))
                with client.makefile("rb") as reader:
                    self.assertEqual(reader.readline(), b"ERR BAD\n")

    def test_trickle_cannot_renew_deadline(self):
        with (
            Server() as s,
            socket.create_connection(("127.0.0.1", s.port), 2) as client,
        ):
            client.settimeout(0.25)
            start = time.monotonic()
            while True:
                try:
                    client.sendall(b"a")
                    self.assertEqual(client.recv(1), b"")
                    break
                except (BrokenPipeError, ConnectionResetError):
                    break
                except socket.timeout:
                    self.assertLess(time.monotonic() - start, 7)
            self.assertGreater(time.monotonic() - start, 4)
            self.assertEqual(s.request("UNKNOWN"), b"ERR BAD\n")
