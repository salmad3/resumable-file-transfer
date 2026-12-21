"""Bound name resolution, TCP and TLS by the caller's deadline."""

import ipaddress
import socket
import ssl
import threading
from concurrent.futures import Future
from concurrent.futures import TimeoutError as LookupTimeout
from time import monotonic

# A platform lookup may outlive every caller. Share one worker per host and
# limit the number of distinct names. Workers never connect or send tokens.
_MAX_LOOKUPS = 32
_pending: dict[str, Future] = {}
_lock = threading.Lock()


def remaining(deadline: float) -> float:
    left = deadline - monotonic()
    if left <= 0:
        raise TimeoutError("request timed out")
    return left


def _resolve(host: str, result: Future) -> None:
    try:
        rows = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
        if not rows:
            raise socket.gaierror("no addresses for host")
        result.set_result(rows)
    except Exception as exc:
        result.set_exception(exc)
    finally:
        with _lock:
            del _pending[host]


def _addresses(host: str, port: int, deadline: float) -> list[tuple[int, tuple]]:
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        if ip.version == 4:
            return [(socket.AF_INET, (host, port))]
        if ip.scope_id is None:
            return [(socket.AF_INET6, (host, port))]
        # Resolve the interface index of a scoped IPv6 literal below.

    with _lock:
        result = _pending.get(host)
        if result is None:
            if len(_pending) >= _MAX_LOOKUPS:
                raise TimeoutError("resolver busy")
            result = _pending[host] = Future()
            try:
                threading.Thread(
                    target=_resolve, args=(host, result), daemon=True
                ).start()
            except BaseException:
                del _pending[host]
                raise
    try:
        rows = result.result(timeout=remaining(deadline))
    except LookupTimeout:
        raise TimeoutError("name resolution timed out") from None
    # Attach the caller's port and preserve the IPv6 flow and scope fields.
    return [(family, (addr[0], port, *addr[2:])) for family, _, _, _, addr in rows]


def _connect(
    family: int, peer: tuple, deadline: float, host: str, tls: ssl.SSLContext | None
) -> socket.socket:
    raw = socket.socket(family, socket.SOCK_STREAM)
    try:
        raw.settimeout(remaining(deadline))
        raw.connect(peer)
        if tls is None:
            return raw
        raw.settimeout(remaining(deadline))
        return tls.wrap_socket(raw, server_hostname=host)
    except BaseException:
        raw.close()
        raise


def dial(
    address: tuple[str, int], deadline: float, tls: ssl.SSLContext | None
) -> socket.socket:
    choices = _addresses(*address, deadline)
    for index, (family, peer) in enumerate(choices):
        # A route can accept TCP and then stall during the handshake.
        now = monotonic()
        until = now + (deadline - now) / (len(choices) - index)
        try:
            return _connect(family, peer, until, address[0], tls)
        except ssl.SSLCertVerificationError:
            raise
        except OSError:
            if index == len(choices) - 1:
                raise
    raise AssertionError("empty address list")
