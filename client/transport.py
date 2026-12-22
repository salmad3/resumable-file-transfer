"""Single-request connections to a local server or a verified TLS endpoint."""

import argparse
import os
import re
import socket
import ssl
import stat
from pathlib import Path
from threading import TIMEOUT_MAX
from time import monotonic

from .dial import dial, remaining


class ProtocolError(Exception):
    """The reply did not match the request."""


class WriteReplyError(ProtocolError):
    """The server may have committed a write despite its invalid reply."""

    outcome_unknown = True


class IncompleteReply(ProtocolError):
    """The transport closed while the client was waiting for bytes."""


class ServerError(Exception):
    """The server returned a protocol error code."""

    def __init__(self, code: str):
        super().__init__(f"server returned ERR {code}")
        self.code = code


def read_token(path: Path) -> str:
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "rb") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o077
        ):
            raise ValueError(
                "use a regular token file owned by you with mode 0600 or 0400"
            )
        token = stream.read(66)
    if not re.fullmatch(rb"[0-9a-f]{64}\n?", token):
        raise ValueError("expected a token of 64 lowercase hex digits")
    return token[:64].decode("ascii")


def connection_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument(
        "--fallback",
        nargs=2,
        metavar=("HOST", "PORT"),
        help="second TLS endpoint for the same service",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        metavar="SECONDS",
        help="total time per wire command across both endpoints (default 10)",
    )
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument(
        "--tls", action="store_true", help="verify the remote server using TLS"
    )
    parser.add_argument(
        "--ca",
        type=Path,
        help="trust this PEM file instead of the system roots (enables TLS)",
    )


def trust_context(ca: Path | None) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    if ca is None:
        context.load_default_certs()
    else:
        context.load_verify_locations(cafile=ca)
    return context


def check_address(host: str, port: int) -> None:
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("expected a port between 1 and 65535")
    if not isinstance(host, str) or not host or "\x00" in host or host.strip() != host:
        raise ValueError("invalid host")


class Transport:
    def __init__(
        self,
        *,
        port: int,
        token_file: Path,
        host: str = "127.0.0.1",
        tls: bool = False,
        ca: Path | None = None,
        fallback: tuple[str, int] | None = None,
        timeout: float = 10.0,
    ):
        check_address(host, port)
        if type(timeout) not in {int, float} or not 0 < timeout <= TIMEOUT_MAX:
            raise ValueError("expected a finite, positive timeout in seconds")
        self._timeout = timeout
        self._tls = trust_context(ca) if tls or ca is not None else None
        if self._tls is None and host not in {"127.0.0.1", "::1"}:
            raise ValueError("use --tls or --ca to connect outside loopback")
        self._addresses = ((host, port),)
        if fallback is not None:
            if self._tls is None:
                raise ValueError("use --tls or --ca with a fallback endpoint")
            if not isinstance(fallback, tuple) or len(fallback) != 2:
                raise ValueError("expected a fallback (host, port) pair")
            check_address(*fallback)
            if fallback == (host, port):
                raise ValueError("choose a distinct fallback endpoint")
            self._addresses += (fallback,)
        self._token = read_token(token_file)

    def _connect(self, address: tuple[str, int], deadline: float) -> socket.socket:
        return dial(address, deadline, self._tls)

    def _request(self, command: str, payload: bytes = b"") -> tuple[str, bytes]:
        if not re.fullmatch(r"[ -~]{1,447}", command):
            raise ValueError("invalid command")
        packet = f"{self._token} {command}\n".encode("ascii") + payload
        read_only = command.startswith(("GET ", "STAT "))
        addresses = self._addresses
        start = monotonic()
        end = start + self._timeout
        for index, address in enumerate(addresses):
            last = index == len(addresses) - 1
            deadline = end if last else start + self._timeout / 2
            started = False
            try:
                with self._connect(address, deadline) as sock:
                    # A write could commit even if send fails. Give it the
                    # remaining time for its reply and never send it twice.
                    if not read_only:
                        deadline = end
                    sock.settimeout(remaining(deadline))
                    started = True
                    send(sock, deadline, packet)
                    return read_reply(sock, deadline, command)
            except (OSError, ProtocolError, ServerError) as exc:
                # Preserve the original error type and distinguish a lost
                # receipt from e.g. a timeout before the TLS handshake.
                if (
                    started
                    and not read_only
                    and (not isinstance(exc, ServerError) or exc.code == "IO")
                ):
                    exc.outcome_unknown = True
                # Only the proxy can report a refusal before dispatch.
                # Keep the same read budget and never resend a started write.
                no_route = isinstance(exc, ServerError) and exc.code == "NOROUTE"
                if isinstance(exc, ssl.SSLCertVerificationError) or not (
                    no_route or isinstance(exc, (OSError, IncompleteReply))
                ):
                    raise
                if not last:
                    # Prefer the other route on the next command, even if
                    # this command has an uncertain outcome.
                    self._addresses = addresses[::-1]
                if last or (started and not read_only):
                    raise
        raise AssertionError("empty endpoint list")


def read_reply(sock: socket.socket, deadline: float, command: str) -> tuple[str, bytes]:
    header, body = read_header(sock, deadline)
    if command.startswith("GET "):
        data = re.fullmatch(r"OK DATA (0|[1-9][0-9]{0,7}) (0|[1-9][0-9]{0,6})", header)
        if not data or int(data[2]) > 1 << 20:
            raise ProtocolError("invalid data header")
        length = int(data[2])
        while len(body) < length:
            body.extend(receive(sock, deadline, length - len(body)))
        if len(body) != length:
            raise ProtocolError("unexpected data length")
    return header, bytes(body)


def send(sock: socket.socket, deadline: float, packet: bytes) -> None:
    pending = memoryview(packet)
    while pending:
        try:
            count = sock.send(pending)
        except (
            BrokenPipeError,
            ConnectionResetError,
            ConnectionAbortedError,
            ssl.SSLError,
        ) as failure:
            # A rejection may have arrived while we were still writing.
            # Preserve a complete ERR line, never infer success here.
            try:
                read_header(sock, deadline)
            except (OSError, ProtocolError):
                raise failure from None
            raise
        if not count:
            raise BrokenPipeError("connection closed while sending")
        pending = pending[count:]
        if pending:
            sock.settimeout(remaining(deadline))


def read_header(sock: socket.socket, deadline: float) -> tuple[str, bytearray]:
    reply = bytearray()
    while b"\n" not in reply:
        reply.extend(receive(sock, deadline, 513 - len(reply)))
    line, _, body = reply.partition(b"\n")
    if not re.fullmatch(rb"[ -~]+", line):
        raise ProtocolError("malformed reply")
    header = line.decode("ascii")
    error = re.fullmatch(r"ERR ([A-Z]{1,16})", header)
    if error:
        if error[1] == "NOROUTE":
            # This is the only explicit refusal that permits a read to move
            # to another ingress. Require exactly one line and a clean end.
            sock.settimeout(remaining(deadline))
            if body or sock.recv(1):
                raise ProtocolError("trailing data after route refusal")
        raise ServerError(error[1])
    return header, body


def receive(sock: socket.socket, deadline: float, size: int) -> bytes:
    if size <= 0:
        raise ProtocolError("reply header too long")
    sock.settimeout(remaining(deadline))
    block = sock.recv(size)
    if not block:
        raise IncompleteReply("connection closed before the reply was complete")
    return block
