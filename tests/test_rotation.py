"""Resume one upload across both restarts of a credential rotation."""

import hashlib
import unittest

from support import NEIGHBOR, OTHER, TOKEN, Server, manifest_bytes

OLD, NEW = TOKEN, OTHER


def accounts(*keys):
    return [(key, "alpha", "alice") for key in keys] + [(NEIGHBOR, "beta", "alice")]


def replace_manifest(path, *keys):
    pending = path.with_suffix(".next")
    pending.touch(mode=0o600, exist_ok=False)
    pending.write_bytes(manifest_bytes(accounts(*keys)))
    pending.replace(path)


class RotationTests(unittest.TestCase):
    def test_upload_survives_key_rotation(self):
        digest = hashlib.sha256(b"abcdef").hexdigest()
        other = hashlib.sha256(b"xyz").hexdigest()
        with Server(limit=1, accounts=accounts(OLD)) as server:

            def expect(key, command, reply, body=b""):
                actual = server.request(command, body, token=key)
                self.assertTrue(
                    actual == reply, f"unexpected {command.split()[0]} reply"
                )

            def check_neighbor():
                expect(NEIGHBOR, f"GET {other} 0 3", b"OK DATA 3 3\nxyz")
                expect(NEIGHBOR, f"STAT {digest}", b"ERR MISSING\n")

            expect(NEIGHBOR, f"PUT {other} 3 0 3", b"OK DONE 3\n", b"xyz")
            expect(OLD, f"PUT {digest} 6 0 2", b"OK PART 2\n", b"ab")
            replace_manifest(server.manifest, OLD, NEW)
            expect(NEW, f"STAT {digest}", b"ERR AUTH\n")
            expect(OLD, f"STAT {digest}", b"OK PART 2\n")

            server.restart()
            check_neighbor()
            expect(NEW, f"STAT {digest}", b"OK PART 2\n")
            expect(NEW, f"PUT {digest} 6 2 2", b"OK PART 4\n", b"cd")
            replace_manifest(server.manifest, NEW)
            expect(OLD, f"STAT {digest}", b"OK PART 4\n")

            server.restart()
            expect(OLD, f"ABORT {digest}", b"ERR AUTH\n")
            expect(NEW, f"PUT {digest} 6 4 2", b"OK DONE 6\n", b"ef")
            expect(NEW, f"GET {digest} 0 6", b"OK DATA 6 6\nabcdef")
            expect(OLD, f"GET {digest} 0 6", b"ERR AUTH\n")
            check_neighbor()
