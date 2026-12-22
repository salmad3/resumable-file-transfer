"""Run a fixed-rate workload against an isolated loopback test endpoint."""

import argparse
import json
import math
import os
import re
import socket
import ssl
import stat
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from traffic import CounterError, route_counts, session_snapshot
from workload import content, read

SECOND = 1_000_000_000
DEADLINE = 5 * SECOND
WINDOW = 10
MAX_TENANTS = 4096


def credentials(path):
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
    ) as stream:
        info = os.fstat(stream.fileno())
        if not (
            stat.S_ISREG(info.st_mode)
            and stat.S_IMODE(info.st_mode) == 0o600
            and info.st_uid == os.geteuid()
            and 130 <= info.st_size <= MAX_TENANTS * 65
        ):
            raise ValueError("expected a private 0600 file with 2 to 4096 test tokens")
        data = stream.read(MAX_TENANTS * 65 + 1)
    lines = data.splitlines(keepends=True)
    if (
        len(data) != info.st_size
        or len(set(lines)) != len(lines)
        or not all(re.fullmatch(rb"[0-9a-f]{64}\n", s) for s in lines)
    ):
        raise ValueError("use one distinct lowercase hexadecimal token per line")
    return [s[:-1] for s in lines]


def remaining(deadline):
    left = deadline - time.monotonic_ns()
    if left <= 0:
        raise TimeoutError
    return left / SECOND


@dataclass(frozen=True)
class Endpoint:
    port: int
    tls: ssl.SSLContext | None

    @contextmanager
    def connect(self, deadline):
        host = "127.0.0.1"
        with socket.create_connection(
            (host, self.port), timeout=remaining(deadline)
        ) as raw:
            if self.tls is None:
                yield raw
            else:
                raw.settimeout(remaining(deadline))
                with self.tls.wrap_socket(raw, server_hostname=host) as secure:
                    yield secure


def request(endpoint, token, command, body=b"", deadline=None):
    if deadline is None:
        deadline = time.monotonic_ns() + DEADLINE
    with endpoint.connect(deadline) as stream:
        stream.settimeout(remaining(deadline))
        stream.sendall(token + b" " + command.encode("ascii") + b"\n" + body)
        reply = bytearray()
        while len(reply) <= 4609:
            stream.settimeout(remaining(deadline))
            block = stream.recv(4609 + 1)
            if not block:
                return bytes(reply)
            reply.extend(block)
        return b"oversized reply"


class Upload:
    """Rotate one incomplete object per tenant without publishing new files."""

    def __init__(self, data):
        digest = sha256(data + data).hexdigest()
        self.stat = f"STAT {digest}"
        self.put = (f"PUT {digest} 8192 0 4096", lambda r: r == b"OK PART 4096\n", data)
        self.abort = (f"ABORT {digest}", lambda r: r == b"OK\n")
        self.pending = False
        self.uncertain = False
        self.lock = threading.Lock()

    def step(self, endpoint, token, deadline):
        # Never overlap writes to the same staged object. After an unknown
        # outcome, leave the rest of its write slots unused until cleanup.
        if not self.lock.acquire(False):
            return None
        try:
            if self.uncertain:
                return None
            op, action = ("abort", self.abort) if self.pending else ("put", self.put)
            self.uncertain = True
            status = classify(endpoint, token, action, deadline)
            if status == "ok":
                self.pending = not self.pending
                self.uncertain = False
            return status, op
        finally:
            self.lock.release()

    def cleanup(self, endpoint, token, deadline):
        if self.uncertain:
            result = request(endpoint, token, self.stat, deadline=deadline)
            if result == b"ERR MISSING\n":
                return True
            if result != b"OK PART 4096\n":
                return False
        elif not self.pending:
            return True
        return request(endpoint, token, self.abort[0], deadline=deadline) == b"OK\n"


@contextmanager
def workload(endpoint, keys):
    hashes = [sha256(content(i)).hexdigest() for i in range(len(keys))]
    plan = []
    uploads = []
    try:
        for i, token in enumerate(keys):
            data = content(i)
            command = f"PUT {hashes[i]} 4096 0 4096"
            if request(endpoint, token, command, data) not in (
                b"OK DONE 4096\n",
                b"ERR EXISTS\n",
            ):
                raise RuntimeError("unable to initialize test object")
            upload = Upload(data)
            if request(endpoint, token, upload.stat) != b"ERR MISSING\n":
                raise RuntimeError("test upload already exists")
            uploads.append((token, upload))
            # Stagger the write phases so a short trial exercises both.
            if i % 5 in (1, 2):
                if upload.step(endpoint, token, time.monotonic_ns() + DEADLINE) != (
                    "ok",
                    "put",
                ):
                    raise RuntimeError("unable to initialize second test object")
            plan.append(
                [
                    ("write", upload),
                    ("get", read(i)),
                    ("write", upload),
                    ("stat", (f"STAT {hashes[i]}", lambda r: r == b"OK DONE 4096\n")),
                    (
                        "neighbor",
                        (
                            f"GET {hashes[(i + 1) % len(keys)]} 0 4096",
                            lambda r: r == b"ERR MISSING\n",
                        ),
                    ),
                ]
            )
        for token, actions in zip(keys, plan, strict=True):
            for label, action in actions:
                if label != "write":
                    command, valid = action
                    if not valid(request(endpoint, token, command)):
                        raise RuntimeError("check account isolation and test data")
        yield plan
    finally:
        cleanup_end = time.monotonic_ns() + 60 * SECOND
        failed = 0
        for token, upload in uploads:
            deadline = min(cleanup_end, time.monotonic_ns() + DEADLINE)
            try:
                if not upload.cleanup(endpoint, token, deadline):
                    failed += 1
            except OSError:
                failed += 1
        if failed:
            raise RuntimeError(f"cleanup did not confirm {failed} upload removals")


def classify(endpoint, token, action, deadline):
    command, check, *body = action
    try:
        reply = request(endpoint, token, command, *body, deadline=deadline)
    except TimeoutError:
        return "deadlines"
    except OSError:
        return "errors"
    if time.monotonic_ns() > deadline:
        return "deadlines"
    if reply == b"ERR NOROUTE\n":
        return "no_route"
    if check(reply):
        return "ok"
    if reply in (b"ERR BUSY\n", b"ERR FULL\n"):
        return "rejections"
    if not reply or reply == b"ERR IO\n":
        return "errors"
    return "mismatches"


def distribution(samples):
    values = sorted(samples)
    if not values:
        return None
    return {
        key: round(values[math.ceil(q * len(values)) - 1] / 1e6, 3)
        for key, q in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99), ("max", 1))
    }


def summary(results):
    drops = Counter(r for r in results if isinstance(r, str))
    samples = [r for r in results if isinstance(r, tuple)]
    counts = Counter(r[0] for r in samples)
    counts["dropped"] = sum(drops.values())
    if len(samples) + counts["dropped"] != len(results):
        raise RuntimeError("missing workload outcome")
    return {
        "attempted": len(results),
        "sent": len(results) - counts["dropped"],
        **{
            k: counts[k]
            for k in (
                "ok",
                "errors",
                "mismatches",
                "deadlines",
                "rejections",
                "no_route",
                "dropped",
            )
        },
        "drop_reasons": dict(drops),
        "operations": dict(Counter(r[1] for r in samples)),
        "lag_ms": distribution(r[2] for r in samples),
        "latency_ms": distribution(r[3] for r in samples),
        "ok_latency_ms": distribution(r[3] for r in samples if r[0] == "ok"),
    }


def measure(opts, endpoint, keys, plan):
    slots = threading.BoundedSemaphore(opts.workers * 2)
    failure = threading.Event()
    results = [None] * (opts.seconds * opts.rate)

    def run(i, due):
        try:
            begin = time.monotonic_ns()
            cycle, tenant = divmod(i, len(keys))
            choices = plan[tenant]
            label, action = choices[(tenant + cycle) % len(choices)]
            if label == "write":
                result = action.step(endpoint, keys[tenant], due + DEADLINE)
                if result is None:
                    results[i] = "upload_pending"
                    return
                status, label = result
            else:
                status = classify(endpoint, keys[tenant], action, due + DEADLINE)
            results[i] = status, label, begin - due, time.monotonic_ns() - due
        except Exception:
            failure.set()
            raise
        finally:
            slots.release()

    # Each arrival has an absolute time, independent of previous replies.
    # At most two waves of workers can be queued or running at a time.
    with ThreadPoolExecutor(opts.workers) as pool:
        start = time.monotonic_ns()
        for i in range(len(results)):
            due = start + i * SECOND // opts.rate
            delay = due - time.monotonic_ns()
            if delay > 0:
                time.sleep(delay / SECOND)
            if time.monotonic_ns() - due > 50_000_000:
                results[i] = "scheduler_late"
                continue
            if not slots.acquire(False):
                results[i] = "queue_full"
                continue
            pool.submit(run, i, due)
    if failure.is_set():
        raise RuntimeError("worker failed during measurement")
    elapsed = (time.monotonic_ns() - start) / SECOND
    block = WINDOW * opts.rate
    return {
        **summary(results),
        "tenants": len(keys),
        "transport": "tls1.3" if endpoint.tls else "tcp",
        "seconds": opts.seconds,
        "workers": opts.workers,
        "rate": opts.rate,
        "elapsed_seconds": round(elapsed, 6),
        "intervals": [
            {"start_second": i // opts.rate, **summary(results[i : i + block])}
            for i in range(0, len(results), block)
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proxy-metrics", type=int, help="local HAProxy exporter port")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument(
        "--ca-file", type=Path, help="require TLS 1.3 and trust this CA for 127.0.0.1"
    )
    parser.add_argument("--accounts", type=Path, required=True)
    parser.add_argument("--seconds", type=int, required=True)
    parser.add_argument("--rate", type=int, required=True)
    parser.add_argument("--workers", type=int, default=16)
    opts = parser.parse_args()
    if not (
        1 <= opts.port <= 65535
        and (opts.proxy_metrics is None or 1 <= opts.proxy_metrics <= 65535)
        and 1 <= opts.rate <= 2000
        and 1 <= opts.seconds <= 3600
        and opts.rate * opts.seconds <= 1_000_000
        and 1 <= opts.workers <= 128
    ):
        parser.error(
            "use port 1..65535, rate 1..2000, seconds 1..3600, workers 1..128 and at most 1M arrivals"
        )
    try:
        keys = credentials(opts.accounts)
        tls = None
        if opts.ca_file:
            tls = ssl.create_default_context(cafile=opts.ca_file)
            tls.minimum_version = ssl.TLSVersion.TLSv1_3
        endpoint = Endpoint(opts.port, tls)
        with workload(endpoint, keys) as plan:
            if opts.proxy_metrics:
                before = session_snapshot(opts.proxy_metrics)
            report = measure(opts, endpoint, keys, plan)
            if opts.proxy_metrics:
                try:
                    after = session_snapshot(opts.proxy_metrics)
                except CounterError as error:
                    report["metrics_error"] = f"final_{error.reason}"
                else:
                    report.update(route_counts(before, after, report["sent"]))
            print(json.dumps(report, sort_keys=True), flush=True)
    except (ValueError, OSError, RuntimeError) as exc:
        parser.error(str(exc))
    return int(report["ok"] != report["attempted"] or "metrics_error" in report)


if __name__ == "__main__":
    raise SystemExit(main())
