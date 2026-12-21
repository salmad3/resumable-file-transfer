"""Exercise the public CLI, token handling and one-shot wire client."""

import errno
import hashlib
import io
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, redirect_stderr
from pathlib import Path
from unittest.mock import call, patch

from support import TOKEN, Server

from client import Client, ProtocolError, ServerError
from client.__main__ import main


@contextmanager
def responder(reply: bytes, tls: ssl.SSLContext | None = None):
    """One blocking loopback connection, with a bounded wait in both directions."""
    with socket.socket() as listener, ThreadPoolExecutor(1) as pool:
        listener.settimeout(5)
        listener.bind(("127.0.0.1", 0))
        listener.listen()

        def respond():
            raw, _ = listener.accept()
            with raw:
                raw.settimeout(5)
                try:
                    sock = tls.wrap_socket(raw, server_side=True) if tls else raw
                except ssl.SSLError:
                    return b""  # A failed handshake must precede the token.
                with sock, sock.makefile("rb") as stream:
                    line = stream.readline(513)
                    sock.sendall(reply)
                    return line

        request = pool.submit(respond)
        yield listener.getsockname()[1], request
        request.result(timeout=5)


def tls_identity(root: Path, name: str = "local-test"):
    key, cert = root / "key.pem", root / "cert.pem"
    config = root / "cert.cnf"
    config.write_text(
        "[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=ext\n"
        f"[dn]\nCN={name}\n[ext]\nsubjectAltName=IP:127.0.0.1\n"
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-config",
            str(config),
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-days",
            "1",
        ],
        check=True,
        capture_output=True,
        timeout=10,
    )
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    return tls, cert


class ClientTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.token = self.root / "token"
        self.token.write_text(TOKEN + "\n")
        self.token.chmod(0o600)

    def cli(self, port: int, *args: str, success=True):
        out = subprocess.run(
            [
                sys.executable,
                "-m",
                "client",
                "--port",
                str(port),
                "--token-file",
                str(self.token),
                *args,
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=15,
        )
        self.assertNotIn(TOKEN, out.stdout + out.stderr)
        self.assertEqual(out.returncode, 0 if success else 1, out.stderr)
        if success:
            self.assertEqual(out.stderr, "")
            return json.loads(out.stdout)
        self.assertEqual(out.stdout, "")
        self.assertNotIn("Traceback", out.stderr)
        return out.stderr

    def test_credentials_and_remote_connections_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "tls"):
            Client(port=1, token_file=self.token, host="example.invalid")
        alias = self.root / "link"
        alias.symlink_to(self.token)
        with self.assertRaises(OSError):
            Client(port=1, token_file=alias)
        self.token.chmod(0o640)
        with self.assertRaisesRegex(ValueError, "0600"):
            Client(port=1, token_file=self.token)
        self.token.chmod(0o600)
        self.token.write_text(TOKEN + "\n\n")
        with self.assertRaisesRegex(ValueError, "token"):
            Client(port=1, token_file=self.token)

    @unittest.skipUnless(
        shutil.which("openssl"), "openssl CLI generates a temporary certificate"
    )
    def test_tls_checks_trust_before_sending_credentials(self):
        tls, cert = tls_identity(self.root)
        with responder(b"ERR MISSING\n", tls) as (port, request):
            with self.assertRaises(ssl.SSLCertVerificationError):
                Client(port=port, token_file=self.token, tls=True).stat("a" * 64)
            self.assertEqual(request.result(timeout=5), b"")
        with responder(b"ERR MISSING\n", tls) as (port, request):
            client = Client(
                port=port, token_file=self.token, host="wrong.invalid", ca=cert
            )
            # Route to loopback without DNS while retaining the requested TLS name.
            with (
                patch(
                    "client.dial.socket.getaddrinfo",
                    return_value=[
                        (socket.AF_INET, socket.SOCK_STREAM, 0, "", ("127.0.0.1", 0))
                    ],
                ),
                self.assertRaises(ssl.SSLCertVerificationError),
            ):
                client.stat("a" * 64)
            self.assertEqual(request.result(timeout=5), b"")
        with responder(b"ERR MISSING\n", tls) as (port, request):
            error = self.cli(port, "--ca", str(cert), "stat", "a" * 64, success=False)
            self.assertIn("MISSING", error)
            self.assertEqual(request.result(), f"{TOKEN} STAT {'a' * 64}\n".encode())

    def test_resume_from_durable_prefix_and_get_identical_bytes(self):
        source = self.root / "source"
        data = bytes(range(256)) * 8192 + b"\x00"
        digest = hashlib.sha256(data).hexdigest()
        source.write_bytes(data)
        expected = {"sha256": digest, "size": len(data), "state": "done"}
        with Server() as server:
            request = f"PUT {digest} {len(data)} 0 257"
            self.assertEqual(server.request(request, data[:257]), b"OK PART 257\n")
            server.stop(crash=True)
            server.start()
            port = server.port
            partial = self.cli(port, "stat", digest)
            self.assertEqual(partial, {"sha256": digest, "size": 257, "state": "part"})
            self.assertEqual(self.cli(port, "put", str(source)), expected)
            client = Client(port=port, token_file=self.token)
            self.assertEqual(client.put(source), client.stat(digest))
            target = self.root / "received"
            self.assertEqual(self.cli(port, "get", digest, str(target)), expected)
            self.assertEqual(target.read_bytes(), data)
            self.assertEqual(target.stat().st_mode & 0o077, 0)
            self.assertIn(
                "exists", self.cli(port, "get", digest, str(target), success=False)
            )

    def test_prefix_as_long_as_source_needs_explicit_abort(self):
        source = self.root / "source"
        source.write_bytes(b"abc")
        digest = hashlib.sha256(b"abc").hexdigest()
        with Server() as server:
            self.assertEqual(
                server.request(f"PUT {digest} 4 0 3", b"abc"), b"OK PART 3\n"
            )
            client = Client(port=server.port, token_file=self.token)
            with self.assertRaisesRegex(ValueError, "abort"):
                client.put(source)
            self.assertEqual(client.stat(digest).size, 3)
            self.assertEqual(
                self.cli(server.port, "abort", digest), {"aborted": digest}
            )
            with self.assertRaisesRegex(ServerError, "MISSING"):
                client.stat(digest)
            self.assertEqual(client.put(source).state, "done")

    def test_empty_object_and_destination_races(self):
        source = self.root / "empty"
        source.touch()
        target = self.root / "target"
        with Server() as server:
            client = Client(port=server.port, token_file=self.token)
            empty = client.put(source)
            self.assertEqual(client.get(empty.sha256, target), empty)
            self.assertEqual(target.read_bytes(), b"")
            target.unlink()
            target.symlink_to(self.root / "absent")
            with self.assertRaises(FileExistsError):
                client.get(empty.sha256, target)
            self.assertTrue(target.is_symlink())
            target.unlink()
            link = os.link

            def compete(stage, dest):
                target.write_bytes(b"other writer")
                link(stage, dest)

            with (
                patch("client.transfer.os.link", compete),
                self.assertRaises(FileExistsError),
            ):
                client.get(empty.sha256, target)
            self.assertEqual(target.read_bytes(), b"other writer")
            self.assertFalse(list(self.root.glob(".download-*")))

    def test_rejects_truncated_inconsistent_or_corrupt_replies(self):
        target = self.root / "must-remain-absent"
        digest = hashlib.sha256(b"abc").hexdigest()
        for reply in [
            b"OK DATA 3 3\nab",
            b"OK DATA 3 2\nab",
            b"OK DATA 3 3\nxyz",
            b"OK DATA 67108865 1\na",
            b"OK DATA 1 1048577\n",
            b"X" * 513 + b"\n",
        ]:
            with self.subTest(reply=reply[:30]), responder(reply) as (port, _):
                client = Client(port=port, token_file=self.token)
                with self.assertRaises(ProtocolError):
                    client.get(digest, target)
                self.assertFalse(target.exists())
                self.assertFalse(list(self.root.glob(".download-*")))

    def test_lost_acknowledgements_require_an_explicit_resume(self):
        source = self.root / "source"
        data = bytes(1 << 20) + b"x"
        source.write_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        with Server() as server:
            client = Client(port=server.port, token_file=self.token)
            request = client._request

            def suppress_put(command, payload=b""):
                result = request(command, payload)
                if command.startswith("PUT "):
                    raise ProtocolError("reply lost after the server wrote the chunk")
                return result

            # Lose the acknowledgement of the first chunk, then of publication.
            for state, size in [("part", 1 << 20), ("done", len(data))]:
                with patch.object(
                    client, "_request", side_effect=suppress_put
                ) as calls:
                    with self.assertRaisesRegex(ProtocolError, "reply lost"):
                        client.put(source)
                    self.assertEqual(calls.call_count, 2)  # one STAT, one PUT
                status = client.stat(digest)
                self.assertEqual((status.state, status.size), (state, size))
            with patch.object(client, "_request", wraps=request) as calls:
                self.assertEqual(client.put(source), status)
                self.assertEqual(
                    calls.call_args_list,
                    [
                        call(f"STAT {digest}"),
                        call(f"GET {digest} 0 1048576"),
                        call(f"GET {digest} 1048576 1048576"),
                    ],
                )

    def test_duplicate_put_checks_existing_bytes_after_restart(self):
        source = self.root / "source"
        source.write_bytes(bytes(8192) + b"a")
        with Server() as server:
            uploaded = Client(port=server.port, token_file=self.token).put(source)
            server.stop()
            blob = server.root / "alpha" / f"{uploaded.sha256}.blob"
            with blob.open("r+b") as data:
                data.seek(-1, os.SEEK_END)
                data.write(b"b")
            server.start()
            client = Client(port=server.port, token_file=self.token)
            self.assertEqual(client.stat(uploaded.sha256), uploaded)
            with self.assertRaisesRegex(ProtocolError, "digest mismatch"):
                client.put(source, chunk=4096)
            target = self.root / "copy"
            with self.assertRaisesRegex(ProtocolError, "digest mismatch"):
                client.get(uploaded.sha256, target, chunk=4096)
            self.assertFalse(target.exists())
            self.assertEqual(blob.read_bytes(), bytes(8192) + b"b")
            error = self.cli(server.port, "put", str(source), success=False)
            self.assertIn("check the stored copy", error)
            self.assertNotIn("rerun put", error)
            error = self.cli(
                server.port, "get", uploaded.sha256, str(target), success=False
            )
            self.assertIn("stored copy", error)
            self.assertNotIn("source", error)
            self.assertFalse(target.exists())

    def test_replaced_source_during_duplicate_check(self):
        source = self.root / "source"
        source.write_bytes(b"first")
        replacement = self.root / "replacement"
        replacement.write_bytes(b"later")
        with Server() as server:
            client = Client(port=server.port, token_file=self.token)
            status = client.put(source)
            request = client._request

            def replace(command, payload=b""):
                result = request(command, payload)
                if command.startswith("STAT "):
                    replacement.replace(source)
                return result

            with (
                patch.object(client, "_request", side_effect=replace),
                self.assertRaisesRegex(ValueError, "source path changed"),
            ):
                client.put(source)
            self.assertEqual(client.stat(status.sha256), status)

    def test_same_size_change_while_waiting_for_ack(self):
        source = self.root / "source"
        source.write_bytes(b"first")
        with Server() as server:
            client = Client(port=server.port, token_file=self.token)
            request = client._request

            def change(command, payload=b""):
                result = request(command, payload)
                if command.startswith("PUT "):
                    source.write_bytes(b"later")
                    os.utime(source, (1, 1))
                return result

            with (
                patch.object(client, "_request", side_effect=change),
                self.assertRaisesRegex(ValueError, "source changed"),
            ):
                client.put(source)
            old = hashlib.sha256(b"first").hexdigest()
            self.assertEqual(client.stat(old).state, "done")
            self.assertNotEqual(client.put(source).sha256, old)

    def test_connection_failure_after_send_prints_recovery_advice(self):
        command = ["abort", "a" * 64]
        argv = [
            "client",
            "--tls",
            "--port",
            "1",
            "--token-file",
            str(self.token),
            *command,
        ]
        for failure in (
            ssl.SSLEOFError(),
            ssl.SSLZeroReturnError(),
            ConnectionAbortedError(),
            OSError(errno.ENETRESET, "network reset"),
        ):
            with (
                self.subTest(error=type(failure).__name__),
                patch.object(sys, "argv", argv),
                patch.object(Client, "_connect") as connect,
                redirect_stderr(io.StringIO()) as diagnostic,
            ):
                sock = connect.return_value.__enter__.return_value
                sock.send.side_effect = len
                sock.recv.side_effect = failure
                self.assertEqual(main(), 1)
                self.assertEqual(sock.send.call_count, 1)
                self.assertIn("other writers", diagnostic.getvalue())
                self.assertNotIn(TOKEN, diagnostic.getvalue())
        for failure in (ssl.SSLCertVerificationError(), TimeoutError(), ssl.SSLError()):
            with (
                self.subTest(before_send=type(failure).__name__),
                patch.object(sys, "argv", argv),
                patch.object(Client, "_connect", side_effect=failure),
                redirect_stderr(io.StringIO()) as diagnostic,
            ):
                self.assertEqual(main(), 1)
                self.assertNotIn("other writers", diagnostic.getvalue())
        bad_ca = self.root / "invalid.pem"
        bad_ca.write_text("invalid certificate")
        error = self.cli(1, "--ca", str(bad_ca), *command, success=False)
        self.assertNotIn("other writers", error)

    def test_ambiguous_abort_warns_against_replay(self):
        for reply in [b"", b"ERR IO\n"]:
            with responder(reply) as (port, _):
                error = self.cli(port, "abort", "a" * 64, success=False)
                self.assertIn("other writers", error)
                self.assertNotIn("rejected", error)

    def test_requires_a_stable_regular_source(self):
        source = self.root / "source"
        link = self.root / "alias"
        source.touch()
        link.symlink_to(source)
        with Server(limit=1) as server:
            client = Client(port=server.port, token_file=self.token)
            with self.assertRaises(OSError):
                client.put(link)
            with source.open("wb") as stream:
                stream.truncate((64 << 20) + 1)
            with self.assertRaisesRegex(ValueError, "64 MiB"):
                client.put(source)
            source.write_bytes(bytes((1 << 20) + 1))
            original = hashlib.sha256(source.read_bytes()).hexdigest()
            request = client._request

            def mutate(command, payload=b""):
                result = request(command, payload)
                if command.startswith("PUT "):
                    source.write_bytes(b"changed")
                return result

            args = [
                "client",
                "--port",
                str(server.port),
                "--token-file",
                str(self.token),
                "put",
                str(source),
            ]
            with (
                patch.object(Client, "_request", side_effect=mutate),
                patch.object(sys, "argv", args),
                redirect_stderr(io.StringIO()) as diagnostic,
            ):
                self.assertEqual(main(), 1)
            message = diagnostic.getvalue()
            self.assertIn("source changed", message)
            self.assertIn(f"stat {original}", message)
            self.assertIn("1048576", message)
            self.assertEqual(client.stat(original).size, 1 << 20)
            with self.assertRaisesRegex(ServerError, "FULL"):
                client.put(source)
            client.abort(original)
            self.assertEqual(client.put(source).state, "done")

    def test_smaller_chunks_and_conflicting_publication(self):
        source = self.root / "source"
        source.write_bytes(bytes(8193))
        target = self.root / "target"
        with Server() as server:
            client = Client(port=server.port, token_file=self.token)
            with patch.object(client, "_request", wraps=client._request) as calls:
                status = client.put(source, chunk=4096)
                sizes = [len(call.args[1]) for call in calls.call_args_list[1:]]
                self.assertEqual(sizes, [4096, 4096, 1])
            self.cli(server.port, "get", status.sha256, str(target), "--chunk", "4096")
            self.assertEqual(source.read_bytes(), target.read_bytes())
            for chunk in (4095, 1048577):
                with self.assertRaises(ValueError):
                    client.put(source, chunk=chunk)

            # A competing client completes the same digest just before PUT.
            source.write_bytes(b"concurrent")
            request = client._request

            def race(command, payload=b""):
                if command.startswith("PUT "):
                    request(command, payload)
                return request(command, payload)

            with patch.object(client, "_request", side_effect=race):
                self.assertEqual(client.put(source).state, "done")

    def test_inconsistent_acknowledgements_and_lengths(self):
        source = self.root / "source"
        source.write_bytes(bytes(4097))
        client = Client(port=1, token_file=self.token)
        for bad in ("OK PART 4095", "OK DONE 4096"):
            script = [ServerError("MISSING"), (bad, b"")]
            with (
                patch.object(client, "_request", side_effect=script),
                self.assertRaisesRegex(ProtocolError, "offset or state"),
            ):
                client.put(source, chunk=4096)
        target = self.root / "target"
        script = [("OK DATA 4097 4096", bytes(4096)), ("OK DATA 4098 2", bytes(2))]
        with (
            patch.object(client, "_request", side_effect=script),
            self.assertRaisesRegex(ProtocolError, "inconsistent download length"),
        ):
            client.get("a" * 64, target, chunk=4096)
        self.assertFalse(target.exists())

    def test_early_rejection_and_total_request_timeout(self):
        client = Client(port=1, token_file=self.token)
        with patch.object(client, "_connect") as connect:
            sock = connect.return_value.__enter__.return_value
            sock.send.side_effect = [10, BrokenPipeError()]
            sock.recv.return_value = b"ERR BUSY\n"
            with self.assertRaisesRegex(ServerError, "BUSY"):
                client._request(f"PUT {'a' * 64} 1 0 1", b"x")
            for code in ("BUSY", "EXISTS"):
                sock.send.side_effect = [10, ssl.SSLEOFError()]
                sock.recv.return_value = f"ERR {code}\n".encode()
                with self.assertRaisesRegex(ServerError, code):
                    client._request(f"PUT {'a' * 64} 1 0 1", b"x")
            sock.send.side_effect = [10, ssl.SSLEOFError()]
            sock.recv.return_value = b"OK DONE 1\n"
            with self.assertRaises(ssl.SSLEOFError):
                client._request(f"PUT {'a' * 64} 1 0 1", b"x")
            sock.send.side_effect = [1, 1]
            with (
                patch("client.transport.monotonic", return_value=0),
                patch("client.dial.monotonic", side_effect=[0.1, 10.1]),
                self.assertRaises(TimeoutError),
            ):
                client.stat("a" * 64)
