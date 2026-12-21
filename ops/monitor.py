"""Probe each backend through the public wire protocol on an empty tenant."""

import argparse
import asyncio
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from ports import BACKENDS, ports

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from client.transport import read_token

PREFIX = "file_transfer"
COMMAND = "STAT " + "0" * 64
INTERVAL = 1.0
MAX_AGE = 2.5
RESULTS = ("success", "timeout", "transport", "reply")


@dataclass
class Probe:
    counts: Counter = field(default_factory=Counter)
    duration: float = 0.0
    finished: float = 0.0
    last_success: float = 0.0
    passed: bool = False
    start_delay: float = 0.0
    late_successes: int = 0

    def ready(self):
        return self.passed and time.monotonic() - self.finished < MAX_AGE

    async def run(self, port, packet):
        due = time.monotonic()
        while True:
            started = time.monotonic()
            self.start_delay = max(0.0, started - due)
            try:
                result = await asyncio.wait_for(check(port, packet), timeout=INTERVAL)
            except asyncio.TimeoutError:
                result = "timeout"
            except OSError:
                result = "transport"
            self.record(started, result)
            due = max(started + INTERVAL, self.finished)
            await asyncio.sleep(max(0, due - time.monotonic()))

    def record(self, started, result):
        self.finished = time.monotonic()
        self.duration = self.finished - started
        # An event loop pause can delay the timeout callback past a buffered reply.
        if self.duration > INTERVAL:
            if result == "success":
                self.late_successes += 1
            result = "timeout"
        self.counts[result] += 1
        self.passed = result == "success"
        if self.passed:
            self.last_success = time.time()


async def check(port, packet):
    reader, writer = await asyncio.open_connection("127.0.0.1", port, limit=512)
    try:
        writer.write(packet)
        await writer.drain()
        expected = b"ERR MISSING\n"
        try:
            line = await reader.readexactly(len(expected))
        except asyncio.IncompleteReadError:
            return "reply"
        return "success" if line == expected and not await reader.read(1) else "reply"
    finally:
        writer.close()


def metrics(probes):
    lines = []
    for suffix, description, read in (
        (
            "probe_start_delay_seconds",
            "Seconds late starting the current probe.",
            lambda p: p.start_delay,
        ),
        (
            "probe_late_replies_total",
            "Successful replies that missed the probe deadline.",
            lambda p: p.late_successes,
        ),
        (
            "backend_ready",
            "One when the latest probe succeeded and remains fresh.",
            lambda p: int(p.ready()),
        ),
        (
            "probe_duration_seconds",
            "Elapsed time for the latest completed probe.",
            lambda p: p.duration,
        ),
        (
            "probe_last_success_timestamp_seconds",
            "Unix time of the last successful probe, or zero.",
            lambda p: p.last_success,
        ),
    ):
        metric = f"{PREFIX}_{suffix}"
        lines.append(f"# HELP {metric} {description}")
        kind = "counter" if suffix.endswith("_total") else "gauge"
        lines.append(f"# TYPE {metric} {kind}")
        for name, probe in probes.items():
            lines.append(f'{metric}{{backend="{name}"}} {read(probe)}')
    metric = f"{PREFIX}_probes_total"
    lines.append(f"# HELP {metric} Completed readiness probes by outcome.")
    lines.append(f"# TYPE {metric} counter")
    for name, probe in probes.items():
        for result in RESULTS:
            lines.append(
                f'{metric}{{backend="{name}",result="{result}"}} {probe.counts[result]}'
            )
    return "\n".join(lines) + "\n"


def respond(path, probes):
    if path == "/metrics":
        return "200 OK", metrics(probes)
    for name, probe in probes.items():
        if path == f"/ready/{name}":
            if probe.ready():
                return "200 OK", "ready\n"
            return "503 Service Unavailable", "unavailable\n"
    return "404 Not Found", "unknown endpoint\n"


async def serve(args, packet):
    probes = {name: Probe() for name in BACKENDS}
    slots = asyncio.Semaphore(32)

    async def handle(reader, writer):
        try:
            if slots.locked():
                return
            async with slots:
                headers = await asyncio.wait_for(
                    reader.readuntil(b"\r\n\r\n"), timeout=1
                )
                method, path, _ = headers.split(b"\r\n", 1)[0].decode("ascii").split()
                status, body = respond(path if method == "GET" else "", probes)
                writer.write(
                    (
                        f"HTTP/1.1 {status}\r\nConnection: close\r\n"
                        "Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
                        f"Content-Length: {len(body)}\r\n\r\n{body}"
                    ).encode("ascii")
                )
                await asyncio.wait_for(writer.drain(), timeout=1)
        except (
            asyncio.TimeoutError,
            OSError,
            ValueError,
            asyncio.IncompleteReadError,
            asyncio.LimitOverrunError,
        ):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", args.metrics, limit=4096)
    async with server:
        print(f"READY {args.metrics}", flush=True)
        await asyncio.gather(
            *(p.run(getattr(args, name), packet) for name, p in probes.items())
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--token-file", required=True, type=Path)
    args = ports(parser)
    try:
        token = read_token(args.token_file)
        asyncio.run(serve(args, f"{token} {COMMAND}\n".encode("ascii")))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
