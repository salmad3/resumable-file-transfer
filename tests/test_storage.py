"""Exercise the wire protocol and reconstructed interrupted disk states."""

import fcntl
import hashlib
import os
import socket
import stat
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from support import NEIGHBOR, OTHER, SERVER, TOKEN, Server

CHUNK = 1 << 20
MAX_BYTES = 64 << 20


def digest(data):
    return hashlib.sha256(data).hexdigest()


def put(server, data, start=0, end=None, *, token=TOKEN):
    chunk = data[start:end]
    return server.request(
        f"PUT {digest(data)} {len(data)} {start} {len(chunk)}", body=chunk, token=token
    )


def race(jobs):
    """Stay within the per-tenant admission bound of eight requests."""
    ready = threading.Barrier(len(jobs), timeout=10)

    def run(job):
        ready.wait()
        return job()

    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        return list(pool.map(run, jobs))


class Storage(unittest.TestCase):
    def test_exact_binary_lengths(self):
        with Server(limit=8) as s:
            payload = bytes(range(256)) * (CHUNK // 256)
            for n in [0, 1, 255, 256, 257, 32769, CHUNK]:
                with self.subTest(n=n):
                    data = payload[:n]
                    h = digest(data)
                    self.assertEqual(put(s, data), f"OK DONE {n}\n".encode())
                    self.assertEqual(
                        s.request(f"GET {h} 0 {CHUNK}"),
                        f"OK DATA {n} {n}\n".encode() + data,
                    )
                    self.assertEqual(
                        s.request(f"GET {h} {n} 1"), f"OK DATA {n} 0\n".encode()
                    )
                    self.assertEqual(s.request(f"GET {h} {n + 1} 1"), b"ERR OFFSET\n")
                    blob = s.root / "alpha" / f"{h}.blob"
                    self.assertEqual(blob.read_bytes(), data)
                    self.assertEqual(stat.S_IMODE(blob.stat().st_mode), 0o600)
                    self.assertEqual(stat.S_IMODE(blob.parent.stat().st_mode), 0o700)

    def test_kill_after_both_acknowledgements(self):
        data = bytes(range(256)) + b"\x00"
        h = digest(data)
        with Server(limit=1) as s:
            self.assertEqual(put(s, data, end=256), b"OK PART 256\n")
            self.assertEqual(s.request(f"GET {h} 0 257"), b"ERR MISSING\n")
            s.stop(crash=True)
            s.start()
            self.assertEqual(s.request(f"STAT {h}"), b"OK PART 256\n")
            self.assertEqual(put(s, data, end=256), b"ERR OFFSET\n")
            self.assertEqual(put(s, data, start=256, token=OTHER), b"OK DONE 257\n")
            s.stop(crash=True)
            s.start()
            self.assertEqual(s.request(f"STAT {h}"), b"OK DONE 257\n")
            self.assertEqual(put(s, data, start=256), b"ERR EXISTS\n")
            self.assertEqual(s.request(f"ABORT {h}"), b"ERR EXISTS\n")
            self.assertEqual(s.request(f"GET {h} 255 20"), b"OK DATA 257 2\n\xff\x00")
            self.assertEqual(s.request(f"GET {h} 3 1"), b"OK DATA 257 1\n\x03")

    def test_quota_and_isolation_after_restart(self):
        data = b"tenant-private"
        h = digest(data)
        with Server(limit=1) as s:
            self.assertEqual(put(s, data, end=1), b"OK PART 1\n")
            s.restart()
            self.assertEqual(put(s, b"other"), b"ERR FULL\n")
            self.assertEqual(put(s, b"other", start=1), b"ERR OFFSET\n")
            self.assertEqual(s.request(f"ABORT {h}", token=NEIGHBOR), b"ERR MISSING\n")
            self.assertEqual(s.request(f"STAT {h}", token=NEIGHBOR), b"ERR MISSING\n")
            self.assertEqual(put(s, data, token=NEIGHBOR), b"OK DONE 14\n")
            self.assertEqual(s.request(f"GET {h} 0 1"), b"ERR MISSING\n")
            self.assertEqual(s.request(f"ABORT {h}", token=OTHER), b"OK\n")
            self.assertEqual(s.request(f"ABORT {h}"), b"ERR MISSING\n")
            self.assertEqual(put(s, b"other"), b"OK DONE 5\n")
            self.assertEqual(
                s.request(f"GET {h} 0 1", token=NEIGHBOR), b"OK DATA 14 1\nt"
            )

    @staticmethod
    def limit_writes(server, size):
        # Only the child inherits this limit. Ignoring SIGXFSZ makes a write
        # past the boundary fail with EFBIG instead of terminating the server.
        wrapper = server.root.parent / "limited"
        wrapper.write_text(
            "#!/usr/bin/env python3\n"
            "import os, resource, signal, sys\n"
            "signal.signal(signal.SIGXFSZ, signal.SIG_IGN)\n"
            f"resource.setrlimit(resource.RLIMIT_FSIZE, ({size}, {size}))\n"
            f"sys.argv[0] = {str(SERVER)!r}\n"
            "os.execv(sys.argv[0], sys.argv)\n"
        )
        wrapper.chmod(0o700)
        server.binary = wrapper

    def test_file_size_limit_releases_failed_first_put(self):
        server = Server(limit=1)
        self.limit_writes(server, 1)
        with server as s:
            self.assertEqual(put(s, b"ab"), b"ERR IO\n")
            self.assertEqual(s.request(f"STAT {digest(b'ab')}"), b"ERR MISSING\n")
            self.assertEqual(put(s, b"x"), b"OK DONE 1\n")

    def test_failed_append_preserves_prefix_and_quota(self):
        data = b"correct data"
        key = digest(data)
        with Server(limit=1) as server:
            self.assertEqual(put(server, data, end=3), b"OK PART 3\n")
            server.stop()
            # Only the first byte of this append fits. A rollback must restore
            # the acknowledged prefix even if the caller retries after a crash.
            self.limit_writes(server, 4)
            server.start()
            self.assertEqual(put(server, data, start=3), b"ERR IO\n")
            self.assertEqual(server.request(f"STAT {key}"), b"OK PART 3\n")
            self.assertEqual(put(server, b"new"), b"ERR FULL\n")
            self.assertEqual(put(server, b"new", token=NEIGHBOR), b"OK DONE 3\n")
            server.stop(crash=True)
            server.binary = SERVER
            server.start()
            self.assertEqual(put(server, data, start=3), b"OK DONE 12\n")
            self.assertEqual(
                server.request(f"GET {key} 0 12"), b"OK DATA 12 12\n" + data
            )

    def test_digest_failure_releases_slot(self):
        with Server(limit=1) as s:
            data = b"123456"
            h = digest(data)
            self.assertEqual(put(s, data, end=2), b"OK PART 2\n")
            self.assertEqual(s.request(f"PUT {h} 6 2 4", body=b"3457"), b"ERR DIGEST\n")
            self.assertEqual(s.request(f"STAT {h}"), b"ERR MISSING\n")
            self.assertEqual(list((s.root / "alpha").iterdir()), [])
            self.assertEqual(put(s, data), b"OK DONE 6\n")
            self.assertEqual(
                s.request(f"PUT {h} 6 0 6", body=b"ABCDEF"), b"ERR EXISTS\n"
            )
            self.assertEqual(s.request(f"GET {h} 0 6"), b"OK DATA 6 6\n123456")

    def test_invalid_numbers_and_names(self):
        h = digest(b"abc")
        bad = [
            f"STAT {h.upper()}",
            f"STAT {h[:-1]}",
            f"ABORT {h} 0",
            "STAT ../alpha",
            f"GET {h} -1 10",
            f"GET {h} 0 0",
            f"GET {h} 1 01",
            f"GET {h} {MAX_BYTES + 1} 1",
            f"GET {h} 1 {CHUNK + 1}",
            f"PUT {h} 0 0 1",
            f"PUT {h} 1 0 0",
            f"PUT {h} 2 1 2",
            f"PUT {h} 1 2 1",
            f"PUT {h} {MAX_BYTES + 1} 0 1",
            f"PUT {h} {MAX_BYTES} 0 {CHUNK + 1}",
            f"PUT {h} 18446744073709551616 0 1",
            f"PUT {h} 1 +0 1",
            f"PUT {h} 1 0 01",
        ]
        with Server(limit=1) as s:
            for command in bad:
                with self.subTest(command=command):
                    self.assertEqual(s.request(command), b"ERR BAD\n")
            self.assertEqual(s.request(f"STAT {h}"), b"ERR MISSING\n")
            self.assertEqual(
                s.request(f"PUT {h} {MAX_BYTES} 0 1", body=b"a"), b"OK PART 1\n"
            )
            self.assertEqual(s.request(f"PUT {h} 3 1 2", body=b"bc"), b"OK DONE 3\n")

    def test_short_body_never_reaches_disk(self):
        data = b"lost connection"
        h = digest(data)
        with Server(limit=1) as s:
            for offset, status in [(0, b"ERR MISSING\n"), (4, b"OK PART 4\n")]:
                if offset:
                    self.assertEqual(put(s, data, end=offset), status)
                for end in range(offset, len(data)):
                    header = (
                        f"{TOKEN} PUT {h} {len(data)} {offset} {len(data) - offset}\n"
                    )
                    with socket.create_connection(
                        ("127.0.0.1", s.port), timeout=8
                    ) as conn:
                        conn.sendall(header.encode() + data[offset:end])
                        conn.shutdown(socket.SHUT_WR)
                        with conn.makefile("rb") as reply:
                            self.assertEqual(reply.read(), b"ERR BAD\n")
                    self.assertEqual(s.request(f"STAT {h}"), status)
            self.assertEqual(put(s, data, start=4), b"OK DONE 15\n")

    def test_stalled_body_holds_no_storage_lock(self):
        h = digest(b"ab")
        with (
            Server(limit=2) as s,
            socket.create_connection(("127.0.0.1", s.port), timeout=8) as conn,
        ):
            conn.sendall(f"{TOKEN} PUT {h} 2 0 2\na".encode())
            self.assertEqual(s.request(f"STAT {h}"), b"ERR MISSING\n")
            self.assertEqual(put(s, b"xyz"), b"OK DONE 3\n")
            conn.sendall(b"b")
            with conn.makefile("rb") as reply:
                self.assertEqual(reply.read(), b"OK DONE 2\n")

    def test_parallel_append_and_publish_once(self):
        data = b"a" * 256 + b"b"
        h = digest(data)
        with Server(limit=1) as s:
            started = race([lambda: put(s, data, end=256)] * 8)
            self.assertCountEqual(started, [b"OK PART 256\n"] + [b"ERR OFFSET\n"] * 7)
            finished = race([lambda: put(s, data, start=256)] * 8)
            self.assertCountEqual(finished, [b"OK DONE 257\n"] + [b"ERR EXISTS\n"] * 7)
            self.assertEqual(s.request(f"GET {h} 0 257"), b"OK DATA 257 257\n" + data)
            self.assertEqual(put(s, b"next"), b"ERR FULL\n")

    def test_abort_and_final_append_have_one_consistent_outcome(self):
        h = digest(b"ab")
        with Server(limit=1) as s:
            self.assertEqual(put(s, b"ab", end=1), b"OK PART 1\n")
            replies = race(
                [lambda: put(s, b"ab", start=1), lambda: s.request(f"ABORT {h}")]
            )
            replies.append(s.request(f"STAT {h}"))
            self.assertIn(
                replies,
                [
                    [b"OK DONE 2\n", b"ERR EXISTS\n", b"OK DONE 2\n"],
                    [b"ERR OFFSET\n", b"OK\n", b"ERR MISSING\n"],
                ],
            )

    def test_parallel_new_keys_respect_quota(self):
        with Server(limit=4) as s:
            replies = race([lambda i=i: put(s, bytes([i, i]), end=1) for i in range(8)])
            self.assertCountEqual(replies, [b"OK PART 1\n"] * 4 + [b"ERR FULL\n"] * 4)
            s.restart()
            self.assertEqual(put(s, b"other"), b"ERR FULL\n")
            self.assertEqual(len(list((s.root / "alpha").iterdir())), 4)

    def test_partial_left_at_any_length(self):
        data = b"abcd"
        h = digest(data)
        with Server(limit=1) as s:
            self.assertEqual(put(s, data, end=1), b"OK PART 1\n")
            part = s.root / "alpha" / f"{h}.part"
            for n in [0, 3, 4]:
                s.stop()
                part.write_bytes(data[:n])
                s.start()
                self.assertEqual(s.request(f"STAT {h}"), f"OK PART {n}\n".encode())
                self.assertEqual(s.request(f"GET {h} 0 4"), b"ERR MISSING\n")
                self.assertEqual(put(s, b"other"), b"ERR FULL\n")
            self.assertEqual(s.request(f"ABORT {h}"), b"OK\n")
            self.assertEqual(put(s, data), b"OK DONE 4\n")

    def test_interrupted_link_cleanup_counts_once(self):
        data = b"saved"
        h = digest(data)
        with Server(limit=2) as s:
            self.assertEqual(put(s, data), b"OK DONE 5\n")
            s.stop()
            directory = s.root / "alpha"
            part = directory / f"{h}.part"
            os.link(directory / f"{h}.blob", part)
            s.start()
            self.assertEqual(s.request(f"STAT {h}"), b"OK DONE 5\n")
            self.assertFalse(part.exists())
            self.assertEqual(s.request(f"GET {h} 0 6"), b"OK DATA 5 5\nsaved")
            self.assertEqual(put(s, b"next"), b"OK DONE 4\n")
            self.assertEqual(put(s, b"third"), b"ERR FULL\n")

    def test_store_lock_survives_requests_and_releases_on_exit(self):
        with Server(limit=1) as s:
            fd = os.open(s.root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                self.assertEqual(put(s, b"saved"), b"OK DONE 5\n")
                with self.assertRaises(BlockingIOError):
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                s.stop()
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def test_unsafe_disk_state_fails_closed(self):
        for fault in ("directory", "symlink", "hardlink", "mode", "split", "unknown"):
            with self.subTest(fault=fault), Server(limit=2) as s:
                data = b"saved"
                h = digest(data)
                self.assertEqual(put(s, data, token=NEIGHBOR), b"OK DONE 5\n")
                foreign = s.root / "beta" / f"{h}.blob"
                alpha = s.root / "alpha"
                s.stop()
                if fault == "directory":
                    alpha.symlink_to(foreign.parent, target_is_directory=True)
                else:
                    alpha.mkdir(mode=0o700)
                    stage = alpha / f"{h}.part"
                    if fault == "symlink":
                        stage.symlink_to(foreign)
                    elif fault == "hardlink":
                        os.link(foreign, stage)
                    elif fault == "mode":
                        stage.touch(mode=0o600)
                        stage.chmod(0o644)
                    elif fault == "split":
                        stage.touch(mode=0o600)
                        (alpha / f"{h}.blob").touch(mode=0o600)
                    else:
                        (alpha / "unexpected").touch(mode=0o600)
                s.start()
                self.assertEqual(s.request(f"STAT {h}"), b"ERR IO\n")
                self.assertEqual(put(s, data), b"ERR IO\n")
                self.assertEqual(foreign.read_bytes(), data)
                if fault != "hardlink":
                    self.assertEqual(
                        s.request(f"STAT {h}", token=NEIGHBOR), b"OK DONE 5\n"
                    )
