"""Exercise admission limits and graceful shutdown with live connections."""

import hashlib
import resource
import select
import signal
import socket
import time
import unittest
from contextlib import ExitStack

from support import NEIGHBOR, OTHER, SERVER, TOKEN, Server

PROBE = "STAT " + "a" * 64


def receive_line(sock: socket.socket) -> bytes:
    with sock.makefile("rb") as reader:
        return reader.readline(514)


def remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError("admitted uploads did not finish before the deadline")
    return seconds


def wait_for_refusal(port, deadline):
    # A reset can come from a connection already in the accept queue.
    # Only a refused connection proves the listener has closed.
    while True:
        try:
            with socket.create_connection(("127.0.0.1", port), remaining(deadline)):
                pass
        except ConnectionRefusedError:
            return
        except ConnectionResetError:
            pass
        time.sleep(0.01)


class AdmissionTests(unittest.TestCase):
    def test_header_limit_preserves_headroom_and_recovers(self):
        original = resource.getrlimit(resource.RLIMIT_NOFILE)
        server = Server()
        # Only this child lowers its limits. Set both so runtimes that raise
        # their soft limit on startup still see exactly 256 descriptors.
        wrapper = server.root.parent / "limited"
        wrapper.write_text(
            "#!/usr/bin/env python3\n"
            "import os, resource, sys\n"
            "resource.setrlimit(resource.RLIMIT_NOFILE, (256, 256))\n"
            f"sys.argv[0] = {str(SERVER)!r}\n"
            "os.execv(sys.argv[0], sys.argv)\n"
        )
        wrapper.chmod(0o700)
        server.binary = wrapper
        with server as s:
            address = ("127.0.0.1", s.port)
            with ExitStack() as stack:
                # 256 minus 32 queued sockets and 160 reserved handles.
                held = [
                    stack.enter_context(socket.create_connection(address, 2))
                    for _ in range(63)
                ]
                self.assertEqual(s.request(PROBE), b"ERR MISSING\n")
                stack.enter_context(socket.create_connection(address, 2))
                with socket.create_connection(address, 2) as overflow:
                    self.assertEqual(receive_line(overflow), b"ERR BUSY\n")

                # Finish a header that predates overload. A rejection must
                # leave the admitted connections usable.
                held[0].sendall(f"{TOKEN} {PROBE}\n".encode())
                self.assertEqual(receive_line(held[0]), b"ERR MISSING\n")
            self.assertEqual(s.request(PROBE), b"ERR MISSING\n")
        self.assertEqual(resource.getrlimit(resource.RLIMIT_NOFILE), original)

    def reserve_uploads(self, server, stack, deadline):
        address = ("127.0.0.1", server.port)
        bodies = {}
        for n in range(9):
            sock = stack.enter_context(
                socket.create_connection(address, remaining(deadline))
            )
            data = bytes([n])
            digest = hashlib.sha256(data).hexdigest()
            sock.sendall(f"{TOKEN} PUT {digest} 1 0 1\n".encode())
            bodies[sock] = data

        # The server may read the headers in any order. The first BUSY
        # reply proves that all eight other requests have been admitted.
        ready, _, _ = select.select(list(bodies), [], [], remaining(deadline))
        self.assertEqual(len(ready), 1)
        rejected = ready[0]
        rejected.settimeout(remaining(deadline))
        self.assertEqual(receive_line(rejected), b"ERR BUSY\n")
        del bodies[rejected]
        return bodies

    def finish_uploads(self, bodies, deadline):
        for sock, data in bodies.items():
            sock.settimeout(remaining(deadline))
            sock.sendall(data)
        for sock in bodies:
            sock.settimeout(remaining(deadline))
            self.assertEqual(receive_line(sock), b"OK DONE 1\n")

    def test_blocked_bodies_consume_only_their_tenant_budget(self):
        with Server(limit=8) as s, ExitStack() as stack:
            deadline = time.monotonic() + 4
            bodies = self.reserve_uploads(s, stack, deadline)
            self.assertEqual(s.request(PROBE, token=OTHER), b"ERR BUSY\n")
            digest = hashlib.sha256(b"x").hexdigest()
            self.assertEqual(
                s.request(f"PUT {digest} 1 0 1", b"x", token=NEIGHBOR), b"OK DONE 1\n"
            )
            self.finish_uploads(bodies, deadline)
            self.assertEqual(s.request(PROBE), b"ERR MISSING\n")

    def test_shutdown_drains_admitted_uploads(self):
        for sig in (signal.SIGTERM, signal.SIGINT):
            with (
                self.subTest(signal=sig.name),
                Server(limit=8) as s,
                ExitStack() as stack,
            ):
                # Keep the entire drain inside the five-second socket budget.
                deadline = time.monotonic() + 4
                bodies = self.reserve_uploads(s, stack, deadline)
                s.proc.send_signal(sig)
                wait_for_refusal(s.port, deadline)
                self.finish_uploads(bodies, deadline)
                self.assertEqual(s.proc.wait(timeout=remaining(deadline)), 0)
                for data in bodies.values():
                    digest = hashlib.sha256(data).hexdigest()
                    blob = s.root / "alpha" / f"{digest}.blob"
                    self.assertEqual(blob.read_bytes(), data)
