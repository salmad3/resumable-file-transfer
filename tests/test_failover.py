"""Exercise the retry boundary with fresh TLS connections and lost replies."""

import hashlib
import io
import json
import shutil
import socket
import ssl
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from time import monotonic
from unittest.mock import MagicMock, patch

from support import TOKEN
from test_client import responder, tls_identity

from client import Client, ProtocolError, ServerError
from client.__main__ import main
from client.dial import _addresses, _pending, dial

HOST = "127.0.0.1"
DIGEST = "a" * 64
READ = f"STAT {DIGEST}"
REPLY = b"OK PART 1234\n"
MUTATIONS = [f"ABORT {DIGEST}", f"PUT {DIGEST} 0 0 0"]


def connection(reply):
    raw = MagicMock()
    sock = raw.__enter__.return_value
    sock.send.side_effect = len
    if reply == b"ERR NOROUTE\n":
        sock.recv.side_effect = [reply, b""]
    else:
        sock.recv.return_value = reply
    return raw


def closed_port():
    with socket.socket() as unused:
        unused.bind((HOST, 0))
        return unused.getsockname()[1]


@unittest.skipUnless(shutil.which("openssl"), "generate temporary TLS credentials")
class Failover(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.root = Path(temp.name)
        cls.token = cls.root / "token"
        cls.token.touch(mode=0o600)
        cls.token.write_text(TOKEN)
        secondary = cls.root / "secondary"
        secondary.mkdir()
        cls.tls, primary_cert = tls_identity(cls.root, "primary")
        cls.alternate, other_cert = tls_identity(secondary, "secondary")
        cls.cert = cls.root / "trusted.pem"
        cls.cert.write_bytes(primary_cert.read_bytes() + other_cert.read_bytes())

    def client(self, first, second, *, timeout=10):
        return Client(
            port=first,
            fallback=(HOST, second),
            timeout=timeout,
            ca=self.cert,
            token_file=self.token,
        )

    def test_validate_both_endpoints_before_connecting(self):
        with self.assertRaisesRegex(ValueError, "tls"):
            Client(port=1, token_file=self.token, fallback=(HOST, 2))
        for fallback in ((HOST, 1), (HOST, 0), ("", 2), ("a\x00b", 3), (HOST, "4")):
            with self.subTest(fallback=fallback), self.assertRaises(ValueError):
                Client(port=1, token_file=self.token, ca=self.cert, fallback=fallback)
        for value in (0, -1, float("nan"), float("inf"), True):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.client(1, 2, timeout=value)

    def test_first_route_accepts_tls_but_returns_no_reply(self):
        with (
            responder(b"", self.tls) as (first, lost),
            responder(REPLY, self.alternate) as (second, reply),
            redirect_stdout(io.StringIO()) as stdout,
            patch.object(
                sys,
                "argv",
                [
                    "client",
                    "--port",
                    str(first),
                    "--fallback",
                    HOST,
                    str(second),
                    "--timeout",
                    "4",
                    "--ca",
                    str(self.cert),
                    "--token-file",
                    str(self.token),
                    "stat",
                    DIGEST,
                ],
            ),
        ):
            self.assertEqual(main(), 0)
            self.assertEqual(json.loads(stdout.getvalue())["size"], 1234)
            self.assertEqual(lost.result(), f"{TOKEN} {READ}\n".encode())
            self.assertEqual(reply.result(), lost.result())

    def test_refused_connection_can_move_a_write(self):
        with responder(b"OK\n", self.alternate) as (second, sent):
            self.client(closed_port(), second).abort(DIGEST)
            self.assertEqual(sent.result(), f"{TOKEN} {MUTATIONS[0]}\n".encode())

    def test_unresponsive_listener_leaves_a_budget_for_the_second_route(self):
        with (
            socket.socket() as silent,
            responder(REPLY, self.alternate) as (second, sent),
        ):
            silent.bind((HOST, 0))
            silent.listen()
            client = self.client(silent.getsockname()[1], second, timeout=2)
            client._request(READ)
            self.assertEqual(sent.result(), f"{TOKEN} {READ}\n".encode())

    def test_tcp_and_tls_share_the_budget_for_each_resolved_ip(self):
        rows = [
            (socket.AF_INET6, socket.SOCK_STREAM, 0, "", ("::1", 0, 0, 0)),
            (socket.AF_INET, socket.SOCK_STREAM, 0, "", (HOST, 0)),
        ]
        tls = MagicMock()
        first, second = MagicMock(), MagicMock()
        tls.wrap_socket.side_effect = [ssl.SSLError("handshake reset"), second]
        with (
            patch("client.dial.socket.getaddrinfo", return_value=rows),
            patch("client.dial.socket.socket", side_effect=[first, second]),
            patch("client.dial.monotonic", return_value=100),
        ):
            self.assertIs(dial(("one.invalid", 8443), 108, tls), second)
        first.connect.assert_called_once_with(("::1", 8443, 0, 0))
        first.close.assert_called_once()
        self.assertEqual([c.args[0] for c in first.settimeout.call_args_list], [4, 4])
        second.connect.assert_called_once_with((HOST, 8443))
        tls.wrap_socket.assert_called_with(second, server_hostname="one.invalid")

    def test_stalled_resolver_leaves_capacity_for_a_healthy_name(self):
        unblock = threading.Event()
        workers = []

        def delayed(host, port, **kwargs):
            if host == "slow.invalid":
                workers.append(threading.current_thread())
                unblock.wait(5)
            return [(socket.AF_INET, socket.SOCK_STREAM, 0, "", (HOST, 0))]

        with (
            responder(REPLY, self.alternate) as (second, sent),
            patch("client.dial._MAX_LOOKUPS", 2),
            patch("client.dial.socket.getaddrinfo", side_effect=delayed),
            patch("client.transport.dial", wraps=dial) as connect,
        ):
            client = Client(
                host="slow.invalid",
                port=1,
                ca=self.cert,
                token_file=self.token,
                fallback=(HOST, second),
                timeout=1,
            )
            try:
                client._request(READ)
                with self.assertRaises(TimeoutError):
                    _addresses("slow.invalid", 2, monotonic() + 0.02)
                self.assertEqual(
                    _addresses("healthy.invalid", 3, monotonic() + 1),
                    [(socket.AF_INET, (HOST, 3))],
                )
            finally:
                unblock.set()
                for worker in workers:
                    worker.join(2)
            self.assertEqual(len(workers), 1)
            self.assertNotIn("slow.invalid", _pending)
            self.assertEqual(connect.call_count, 2)
            self.assertEqual(sent.result(), f"{TOKEN} {READ}\n".encode())

    def test_certificate_mismatch_on_either_route_stops_before_credentials(self):
        for index in (0, 1):
            with (
                self.subTest(endpoint=index),
                responder(REPLY, self.tls) as (port, sent),
                patch(
                    "client.dial.socket.getaddrinfo",
                    return_value=[
                        (socket.AF_INET, socket.SOCK_STREAM, 0, "", (HOST, port))
                    ],
                ),
                patch("client.transport.dial", wraps=dial) as connect,
            ):
                addresses = [(HOST, closed_port())] * 2
                addresses[index] = ("wrong.invalid", port)
                host, primary = addresses[0]
                client = Client(
                    host=host,
                    port=primary,
                    fallback=addresses[1],
                    ca=self.cert,
                    token_file=self.token,
                )
                with self.assertRaises(ssl.SSLCertVerificationError):
                    client._request(READ)
                self.assertEqual(sent.result(), b"")
                self.assertEqual(connect.call_count, index + 1)

    def test_read_retries_share_one_absolute_deadline(self):
        client = self.client(1, 2, timeout=8)
        with (
            patch("client.transport.monotonic", side_effect=[100, 103]),
            patch("client.dial.monotonic", return_value=103),
            patch.object(
                client,
                "_connect",
                side_effect=[
                    connection(b""),
                    connection(b""),
                ],
            ) as connect,
            self.assertRaises(ProtocolError),
        ):
            client._request(READ)
        self.assertEqual([c.args[1] for c in connect.call_args_list], [104, 108])

    def test_write_can_wait_for_its_reply_past_the_first_route_budget(self):
        client = self.client(1, 2, timeout=8)
        raw = connection(b"OK\n")
        with (
            patch("client.transport.monotonic", return_value=100),
            patch("client.dial.monotonic", side_effect=[103, 107]),
            patch.object(client, "_connect", return_value=raw) as connect,
        ):
            client._request(MUTATIONS[0])
        connect.assert_called_once_with((HOST, 1), 104)
        raw.__enter__.return_value.settimeout.assert_called_with(1)

    def test_server_errors_and_invalid_headers_are_final(self):
        for reply, error in [
            (b"ERR AUTH\n", ServerError),
            (b"ERR IO\n", ServerError),
            (b"\x01\n", ProtocolError),
        ]:
            client = self.client(1, 2)
            with (
                self.subTest(reply=reply),
                patch.object(
                    client, "_connect", return_value=connection(reply)
                ) as connect,
                self.assertRaises(error),
            ):
                client._request(READ)
            connect.assert_called_once()

    def test_route_refusal_moves_reads_but_never_replays_writes(self):
        client = self.client(1, 2)
        with patch.object(
            client,
            "_connect",
            side_effect=[connection(b"ERR NOROUTE\n"), connection(REPLY)],
        ) as connect:
            client._request(READ)
            self.assertEqual([c.args[0][1] for c in connect.call_args_list], [1, 2])

        for command in MUTATIONS:
            client = self.client(1, 2)
            with (
                self.subTest(command=command),
                patch.object(
                    client, "_connect", return_value=connection(b"ERR NOROUTE\n")
                ) as connect,
                self.assertRaisesRegex(ServerError, "NOROUTE") as caught,
            ):
                client._request(command)
            self.assertFalse(getattr(caught.exception, "outcome_unknown", False))
            connect.assert_called_once()

    def test_next_command_prefers_the_other_route_after_a_refused_write(self):
        client = self.client(1, 2)
        with patch.object(
            client,
            "_connect",
            side_effect=[connection(b"ERR NOROUTE\n"), connection(b"ERR BUSY\n")],
        ) as connect:
            with self.assertRaisesRegex(ServerError, "NOROUTE"):
                client._request(MUTATIONS[0])
            connect.assert_called_once()
            with self.assertRaisesRegex(ServerError, "BUSY"):
                client._request(MUTATIONS[1])
            self.assertEqual(
                [call.args[0][1] for call in connect.call_args_list], [1, 2]
            )

    def test_malformed_route_refusal_never_proves_a_write_was_refused(self):
        for chunks in ([b"ERR NOROUTE\nextra"], [b"ERR NOROUTE\n", b"x"]):
            client = self.client(1, 2)
            raw = connection(b"")
            raw.__enter__.return_value.recv.side_effect = chunks
            with (
                self.subTest(chunks=chunks),
                patch.object(client, "_connect", return_value=raw) as connect,
                self.assertRaises(ProtocolError) as caught,
            ):
                client._request(MUTATIONS[0])
            self.assertTrue(getattr(caught.exception, "outcome_unknown", False))
            connect.assert_called_once()

    def test_partial_upload_preserves_an_early_refusal_once(self):
        client = self.client(1, 2)
        raw = connection(b"ERR NOROUTE\n")
        raw.__enter__.return_value.send.side_effect = [150, BrokenPipeError()]
        with (
            patch.object(client, "_connect", return_value=raw) as connect,
            self.assertRaisesRegex(ServerError, "NOROUTE") as caught,
        ):
            client._request(f"PUT {DIGEST} 1048576 0 1048576", bytes(1 << 20))
        self.assertFalse(getattr(caught.exception, "outcome_unknown", False))
        connect.assert_called_once()

    def test_early_rejection_wins_over_a_broken_pipe(self):
        client = self.client(1, 2)
        raw = connection(b"ERR BUSY\n")
        raw.__enter__.return_value.send.side_effect = [1, BrokenPipeError()]
        with (
            patch.object(client, "_connect", return_value=raw) as connect,
            self.assertRaisesRegex(ServerError, "BUSY") as caught,
        ):
            client._request(MUTATIONS[0])
        self.assertFalse(getattr(caught.exception, "outcome_unknown", False))
        connect.assert_called_once()

    def test_writes_never_replay_after_the_first_send_attempt(self):
        for command in MUTATIONS:
            for partial in (False, True):
                client = self.client(1, 2)
                raw = connection(b"")
                if partial:
                    raw.__enter__.return_value.send.side_effect = [1, BrokenPipeError()]
                with (
                    self.subTest(command=command, partial=partial),
                    patch.object(client, "_connect", return_value=raw) as connect,
                    self.assertRaises((ProtocolError, BrokenPipeError)),
                ):
                    client._request(command)
                connect.assert_called_once()

    def test_short_get_restarts_the_chunk_before_writing_it(self):
        data = b"abcdef"
        digest = hashlib.sha256(data).hexdigest()
        target = self.root / "copy"
        with (
            responder(b"OK DATA 6 6\nabc", self.tls) as (first, lost),
            responder(b"OK DATA 6 6\n" + data, self.alternate) as (second, sent),
        ):
            self.client(first, second).get(digest, target)
            self.assertEqual(lost.result(), sent.result())
            self.assertEqual(target.read_bytes(), data)

    def test_lost_upload_ack_requires_stat_before_resuming(self):
        source = self.root / "data"
        data = bytes(4096) + b"z"
        source.write_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        client = self.client(1, 2)
        script = [
            connection(reply)
            for reply in (
                b"ERR MISSING\n",
                b"",
                b"OK PART 4096\n",
                b"OK DONE 4097\n",
            )
        ]
        with patch.object(client, "_connect", side_effect=script) as connect:
            with self.assertRaises(ProtocolError):
                client.put(source, chunk=4096)
            self.assertEqual(connect.call_count, 2)
            self.assertEqual(client.put(source, chunk=4096).size, len(data))
        self.assertEqual([c.args[0][1] for c in connect.call_args_list], [1, 1, 2, 2])
        packets = [
            bytes(raw.__enter__.return_value.send.call_args.args[0]) for raw in script
        ]
        self.assertEqual(packets[2], f"{TOKEN} STAT {digest}\n".encode())
        self.assertEqual(packets[3], f"{TOKEN} PUT {digest} 4097 4096 1\nz".encode())
