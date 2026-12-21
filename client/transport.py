"""Single-request connections to a local server or a verified TLS endpoint."""

import argparse
import os
import re
import socket
import ssl
import stat
from pathlib import Path
from time import monotonic


class ProtocolError(Exception):
    """The reply did not match the request."""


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


class Transport:
    def __init__(
        self,
        *,
        port: int,
        token_file: Path,
        host: str = "127.0.0.1",
        tls: bool = False,
        ca: Path | None = None,
    ):
        if not isinstance(port, int) or not 1 <= port <= 65535:
            raise ValueError("expected a port between 1 and 65535")
        if not host or "\x00" in host:
            raise ValueError("invalid host")
        self._tls = trust_context(ca) if tls or ca is not None else None
        if self._tls is None and host not in {"127.0.0.1", "::1"}:
            raise ValueError("use --tls or --ca to connect outside loopback")
        self._address = (host, port)
        self._token = read_token(token_file)

    def _connect(self) -> socket.socket:
        raw = socket.create_connection(self._address, timeout=10)
        if self._tls is None:
            return raw
        try:
            return self._tls.wrap_socket(raw, server_hostname=self._address[0])
        except BaseException:
            raw.close()
            raise

    def _request(self, command: str, payload: bytes = b"") -> tuple[str, bytes]:
        if not re.fullmatch(r"[ -~]{1,447}", command):
            raise ValueError("invalid command")
        with self._connect() as sock:
            deadline = monotonic() + 10
            send(sock, deadline, f"{self._token} {command}\n".encode("ascii") + payload)
            header, body = read_header(sock, deadline)
            if command.startswith("GET "):
                data = re.fullmatch(
                    r"OK DATA (0|[1-9][0-9]{0,7}) (0|[1-9][0-9]{0,6})", header
                )
                if not data or int(data[2]) > 1 << 20:
                    raise ProtocolError("invalid data header")
                length = int(data[2])
                while len(body) < length:
                    body.extend(receive(sock, deadline, length - len(body)))
                if len(body) != length:
                    raise ProtocolError("unexpected data length")
            return header, bytes(body)


def remaining(deadline: float) -> float:
    left = deadline - monotonic()
    if left <= 0:
        raise TimeoutError("request timed out")
    return left


def send(sock: socket.socket, deadline: float, packet: bytes) -> None:
    pending = memoryview(packet)
    while pending:
        sock.settimeout(remaining(deadline))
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
        raise ServerError(error[1])
    return header, body


def receive(sock: socket.socket, deadline: float, size: int) -> bytes:
    if size <= 0:
        raise ProtocolError("reply header too long")
    sock.settimeout(remaining(deadline))
    block = sock.recv(size)
    if not block:
        raise ProtocolError("connection closed before the reply was complete")
    return block
