"""Schedule complete workflows against a private TLS test deployment."""

import argparse
import errno
import ipaddress
import json
import os
import re
import secrets
import socket
import ssl
import stat
import sys
import time
from array import array
from collections import Counter, defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from contextlib import ExitStack, contextmanager, nullcontext
from hashlib import sha256
from pathlib import Path
from threading import Barrier, BrokenBarrierError, get_native_id
from time import perf_counter_ns

import fleet_profile as profile
from sustain import SECOND, distribution, remaining
from traffic import CounterError, route_counts, session_snapshot

ROOT = Path(__file__).resolve().parents[1]
MAX_TENANTS = 65535  # Reserve a manifest row for the health probe.
NETWORKS = tuple(
    ipaddress.ip_network(cidr)
    for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
)
WINDOW = 30


def private_host(value):
    address = ipaddress.IPv4Address(value)
    if value != "127.0.0.1" and not any(address in network for network in NETWORKS):
        raise ValueError("use 127.0.0.1 or a private IPv4 test address")
    return str(address)


def private_file(path):
    return os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb")


def provision(base, tenants):
    if not 2 <= tenants <= MAX_TENANTS:
        raise ValueError(f"use 2 to {MAX_TENANTS} tenants")
    base.mkdir(mode=0o700)
    with (
        private_file(base / "manifest") as manifest,
        private_file(base / "accounts") as accounts,
    ):
        for i in range(tenants):
            token = secrets.token_hex(32).encode("ascii")
            accounts.write(token + b"\n")
            manifest.write(f"{sha256(token).hexdigest()} fleet{i} client\n".encode())
        probe = secrets.token_hex(32).encode("ascii")
        with private_file(base / "probe.key") as key:
            key.write(probe + b"\n")
        manifest.write(f"{sha256(probe).hexdigest()} probe observer\n".encode())


def credentials(path):
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
    ) as source:
        info = os.fstat(source.fileno())
        if not (
            stat.S_ISREG(info.st_mode)
            and stat.S_IMODE(info.st_mode) == 0o600
            and info.st_uid == os.geteuid()
            and 130 <= info.st_size <= 65 * MAX_TENANTS
        ):
            raise ValueError("use an owner-only 0600 token file")
        raw = source.read(info.st_size + 1)
    rows = raw.splitlines(keepends=True)
    if (
        len(raw) != info.st_size
        or len(set(rows)) != len(rows)
        or not all(re.fullmatch(rb"[0-9a-f]{64}\n", row) for row in rows)
    ):
        raise ValueError("expected distinct test credentials, one per line")
    return [row[:-1] for row in rows]


class TimedReply(bytes):
    """A complete reply with timings from the thread that received it."""

    phases: tuple[int, int, int]


class Endpoint:
    def __init__(self, host, port, ca_file):
        self.host = private_host(host)
        if not 1024 <= port <= 65535:
            raise ValueError("use a test listener on port 1024 to 65535")
        self.port = port
        self.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self.tls.minimum_version = ssl.TLSVersion.TLSv1_3
        self.tls.load_verify_locations(cafile=ca_file)

    def _connect(self, deadline):
        # private_host has already validated the numeric IPv4 address.
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            # TLS 1.3 sends the client Finished and the request separately.
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.settimeout(remaining(deadline))
            sock.connect((self.host, self.port))
            return sock
        except BaseException:
            sock.close()
            raise

    def exchange(self, packet, deadline):
        start = time.monotonic_ns()
        with self._connect(deadline) as raw:
            connected = time.monotonic_ns()
            raw.settimeout(remaining(deadline))
            with self.tls.wrap_socket(raw, server_hostname=self.host) as stream:
                if stream.version() != "TLSv1.3" or stream.session_reused:
                    raise ssl.SSLError("expected a fresh TLS 1.3 handshake")
                secured = time.monotonic_ns()
                stream.settimeout(remaining(deadline))
                stream.sendall(packet)
                reply = bytearray()
                while len(reply) <= profile.MAX_REPLY:
                    stream.settimeout(remaining(deadline))
                    block = stream.recv(min(65536, profile.MAX_REPLY + 1 - len(reply)))
                    if not block:
                        if not reply:
                            raise EmptyReply("empty reply")
                        response = TimedReply(reply)
                        response.phases = (
                            connected - start,
                            secured - connected,
                            time.monotonic_ns() - secured,
                        )
                        return response
                    reply.extend(block)
                raise ValueError("oversized reply")


class Refused(Exception):
    pass


class EmptyReply(ConnectionError):
    pass


class BackendIO(OSError):
    pass


def io_cause(error):
    # Never store arbitrary exception text, token material or server replies.
    if isinstance(error, BackendIO):
        return "backend_io"
    if isinstance(error, EmptyReply):
        return "empty_reply"
    if isinstance(error, ssl.SSLError):
        return "tls"
    if isinstance(error, ConnectionRefusedError):
        return "refused"
    if isinstance(error, ConnectionResetError):
        return "reset"
    if isinstance(error, BrokenPipeError):
        return "broken_pipe"
    if error.errno in (errno.EADDRNOTAVAIL, errno.EADDRINUSE):
        return "local_address"
    return "other_socket"


class Samples(list):
    """Command timings and the I/O cause of a failed workflow, if any."""

    io_cause = None

    def __init__(self):
        super().__init__()
        self.phases = []


class Workflow:
    observe_reply = None

    def __init__(self, endpoint, keys, run_id):
        self.endpoint = endpoint
        self.keys = keys
        self.run_id = run_id

    def run(self, index, due):
        start = time.monotonic_ns()
        samples = Samples()
        tenant = index % len(self.keys)
        expires = due + 15 * SECOND
        status = "ok"
        units = 0

        def call(label, command, expected=None, body=b"", *, neighbor=False, receive=0):
            token = self.keys[(tenant + int(neighbor)) % len(self.keys)]
            packet = token + b" " + command.encode("ascii") + b"\n" + body
            before = time.monotonic_ns()
            deadline = min(expires, before + 5 * SECOND)
            try:
                reply = self.endpoint.exchange(packet, deadline)
                late = time.monotonic_ns() > deadline
                # An audit can retain evidence of a late reply. It cannot
                # change the deadline verdict or issue a second request.
                if self.observe_reply is not None:
                    self.observe_reply(index, label, expected, reply)
                if late:
                    raise TimeoutError
                if isinstance(reply, TimedReply):
                    samples.phases.append(reply.phases)
                if reply == b"ERR NOROUTE\n":
                    raise Refused("no_route")
                if reply == b"ERR BUSY\n":
                    raise Refused("rejected")
                if reply == b"ERR FULL\n":
                    raise Refused("quota")
                if reply == b"ERR IO\n":
                    raise BackendIO("backend unavailable")
                if expected is None:
                    return reply
                header = expected.encode("ascii") + b"\n"
                if not reply.startswith(header) or len(reply) != len(header) + receive:
                    raise ValueError("unexpected response")
                return reply[len(header) :]
            finally:
                samples.append((label, time.monotonic_ns() - before))

        try:
            units = profile.workflow(call, self.run_id, index, len(self.keys))
            if time.monotonic_ns() > expires:
                status = "workflow_timeout"
        except TimeoutError:
            status = "timeout"
        except ssl.SSLCertVerificationError:
            raise
        except OSError as error:
            status = "transport_or_io"
            samples.io_cause = io_cause(error)
        except Refused as reason:
            status = str(reason)
        except ValueError:
            status = "mismatch"
        return status, samples, start - due, time.monotonic_ns() - due, units


class Totals:
    def __init__(self):
        self.outcomes = Counter()
        self.failed_steps = Counter()
        self.io_causes = Counter()
        self.tenants = set()
        self.units = 0
        self.latency = array("Q")
        self.lag = array("Q")
        self.steps = defaultdict(lambda: array("Q"))
        self.phases = {name: array("Q") for name in ("connect", "tls", "request_reply")}

    def record(self, tenant, result):
        status, samples, lag, latency, units = result
        self.outcomes[status] += 1
        if status == "transport_or_io":
            self.io_causes[samples.io_cause] += 1
        self.lag.append(lag)
        self.latency.append(latency)
        if isinstance(samples, Samples):
            for row in samples.phases:
                for values, ns in zip(self.phases.values(), row, strict=True):
                    values.append(ns)
        for label, duration in samples:
            self.steps[label].append(duration)
        if status == "ok":
            self.units += units
            self.tenants.add(tenant)
        elif status == "workflow_timeout":
            self.failed_steps["verification"] += 1
        else:
            self.failed_steps[samples[-1][0] if samples else "prepare"] += 1

    def counts(self):
        counts = self.outcomes
        return {
            "scheduled": sum(counts.values()),
            "completed": len(self.latency),
            "ok": counts["ok"],
            "tenant_successes": len(self.tenants),
            "dropped": counts["scheduler_late"] + counts["queue_full"],
            "failures": {k: count for k, count in counts.items() if k != "ok"},
            "failed_steps": dict(self.failed_steps),
            "io_causes": dict(self.io_causes),
            "commands": sum(map(len, self.steps.values())),
            profile.UNIT: self.units,
        }

    def report(self, *, detail=False):
        # Pair durations before taking percentiles. Only the drained report
        # needs this calculation, so it never holds up the next arrival.
        active = array(
            "Q",
            (
                elapsed - lag
                for elapsed, lag in zip(self.latency, self.lag, strict=True)
            ),
        )
        worker = distribution(active)
        if worker is not None:
            worker["mean"] = round(sum(active) / len(active) / 1e6, 3)
        result = {
            **self.counts(),
            "workflow_ms": distribution(self.latency),
            "dispatch_ms": distribution(self.lag),
            "worker_ms": worker,
        }
        if self.phases["connect"]:
            result["timed_replies"] = len(self.phases["connect"])
            result["command_phase_ms"] = {
                name: distribution(values) for name, values in self.phases.items()
            }
        if detail:
            result["steps"] = {
                k: {"commands": len(v), "latency_ms": distribution(v)}
                for k, v in sorted(self.steps.items())
            }
        return result


def pin_thread(cpus):
    """Linux pid zero addresses the calling thread, including inside a guest."""
    os.sched_setaffinity(0, cpus)
    if os.sched_getaffinity(0) != cpus:
        raise RuntimeError("unable to verify client CPU affinity")
    return get_native_id()


def measured_affinity(scheduler, workers, writer, count):
    """Recheck each distinct Linux thread while both pools are still live."""
    participants = [scheduler, *workers]
    if writer is not None:
        participants.append(writer)
    if len(workers) != count or len(set(participants)) != len(participants):
        raise RuntimeError("missing or duplicate pinned thread")
    dispatch = os.sched_getaffinity(scheduler)
    work = [os.sched_getaffinity(tid) for tid in workers]
    output = os.sched_getaffinity(writer) if writer is not None else None
    if (
        dispatch != {2}
        or any(mask != {0, 1} for mask in work)
        or (writer is not None and output != {0, 1})
    ):
        raise RuntimeError("client CPU affinity changed during trial")
    return {
        "scheduler": sorted(dispatch),
        "workers": sorted(work[0]),
        "worker_count": len(work),
        "checkpoint_writer": sorted(output) if writer is not None else None,
    }


@contextmanager
def dispatch_affinity(isolate):
    if not isolate:
        yield
        return
    if not hasattr(os, "sched_setaffinity") or not hasattr(os, "sched_getaffinity"):
        raise RuntimeError("dispatch isolation requires Linux thread affinity")
    original = os.sched_getaffinity(0)
    if not {0, 1, 2} <= original:
        raise RuntimeError("dispatch isolation requires CPUs 0, 1 and 2")
    try:
        yield pin_thread({2})
    finally:
        pin_thread(original)


class Checkpoints:
    """Emit cumulative aggregates without sorting latency samples on the hot path."""

    def __init__(self, stream, mirror, run_id, total):
        self.stream = stream
        self.mirror = mirror
        self.run_id = run_id
        self.total = total
        self.active = stream is not None or mirror
        self.writer_tid = None

        self.pending = deque()
        self.delays = []
        self.writes = []

    @contextmanager
    def writing(self, isolate):
        if not self.active:
            yield
            return
        # A single writer preserves order. Start it before the first slot.
        with ThreadPoolExecutor(1, thread_name_prefix="checkpoint") as writer:
            self.writer = writer
            if isolate:
                self.writer_tid = writer.submit(pin_thread, {0, 1}).result()
            else:
                writer.submit(perf_counter_ns).result()
            try:
                yield
            except BaseException as error:
                # An abort record may itself fail to flush. Keep the cause
                # of the failed run visible to the controller.
                try:
                    self.collect(wait=True)
                except Exception as failure:
                    raise error from failure
                raise
            else:
                self.collect(wait=True)

    def collect(self, *, wait=False):
        while self.pending and (wait or self.pending[0].done()):
            delay, duration = self.pending.popleft().result()
            self.delays.append(delay)
            self.writes.append(duration)

    def start(self, options, tenants):
        self.start_ns = time.monotonic_ns()
        self.next_ns = self.start_ns + SECOND
        self.emit(
            "start",
            rate_per_second=options.rate,
            scheduled_seconds=options.seconds,
            workers=options.workers,
            tenants=tenants,
        )
        return self.start_ns

    def emit(self, phase, pending=0, **fields):
        if not self.active:
            return
        self.collect()
        now = time.monotonic_ns()
        elapsed = now - self.start_ns
        if phase == "running":
            if now < self.next_ns:
                return
            # A stalled scheduler cannot reconstruct missing observations.
            self.next_ns = self.start_ns + (elapsed // SECOND + 1) * SECOND
        counts = self.total.counts()
        counts["scheduled"] += pending
        record = {
            "phase": phase,
            "service": profile.SCHEMA,
            "run_id": self.run_id,
            "unix_time": time.time(),
            "elapsed_seconds": round(elapsed / SECOND, 6),
            "pending": pending,
            **counts,
            **fields,
        }
        # Snapshot all counts here. Never read the changing Totals from
        # the writer or wait for a blocked sink while scheduling arrivals.
        if len(self.pending) >= 8:
            raise RuntimeError("checkpoint writer backlog exceeded")
        self.pending.append(self.writer.submit(self.write, record, perf_counter_ns()))

    def write(self, record, queued):
        started = perf_counter_ns()
        line = json.dumps(record, separators=(",", ":"), sort_keys=True)
        try:
            if self.stream is not None:
                self.stream.write((line + "\n").encode("ascii"))
                self.stream.flush()
        finally:
            if self.mirror:
                print("checkpoint " + line, file=sys.stderr, flush=True)
        return started - queued, perf_counter_ns() - started

    def drain(self, pending):
        if not self.active:
            yield from as_completed(tuple(pending))
            return
        # Keep reporting even when every remaining worker is blocked.
        while pending:
            timeout = max(0, self.next_ns - time.monotonic_ns()) / SECOND
            done, _ = wait(pending, timeout=timeout, return_when=FIRST_COMPLETED)
            yield from done
            self.emit("running", len(pending))


def measure(options, endpoint, keys):
    run_id = secrets.token_hex(12)
    worker = Workflow(endpoint, keys, run_id)
    total = Totals()
    intervals = defaultdict(Totals)
    offered = options.rate * options.seconds
    if offered < len(keys):
        raise ValueError("schedule at least one workflow per tenant")
    limit = profile.MAX_PER_TENANT
    if limit is not None and offered > len(keys) * limit:
        raise ValueError(f"schedule at most {limit} workflows per tenant")

    path = getattr(options, "checkpoint", None)
    mirror = getattr(options, "checkpoint_stderr", False)
    with private_file(path) if path is not None else nullcontext() as stream:
        progress = Checkpoints(stream, mirror, run_id, total)
        return schedule(options, worker, total, intervals, progress)


class WorkerStartupError(RuntimeError):
    """The fixed client pool was unavailable before the first slot."""


def prepare_workers(pool, count, isolate=False):
    """Start the entire fixed pool without sending any warmup traffic."""
    # An idle thread cannot satisfy a second slot until every worker
    # exists. A failed start must abort the trial before its first arrival.
    ready = Barrier(count, timeout=5)

    def prepare():
        ready.wait()
        if isolate:
            return pin_thread({0, 1})

    jobs = [pool.submit(prepare) for _ in range(count)]
    try:
        return [job.result() for job in jobs]
    except BrokenBarrierError as error:
        raise WorkerStartupError("worker startup timed out") from error


def schedule(options, worker, total, intervals, progress):
    isolate = getattr(options, "isolate_dispatch", False)
    with dispatch_affinity(isolate) as scheduler, progress.writing(isolate):
        report = run_schedule(options, worker, total, intervals, progress, scheduler)
    if progress.active:
        report.update(
            checkpoint_writes=len(progress.writes),
            checkpoint_write_ms=distribution(progress.writes),
            checkpoint_delay_ms=distribution(progress.delays),
        )
    return report


def run_schedule(options, worker, total, intervals, progress, scheduler):
    offered = options.rate * options.seconds
    keys = worker.keys
    arrivals = array("Q")
    wakeups = array("Q")
    collection = array("Q")
    misses = {}

    def record(index, result):
        for bucket in (total, intervals[index // (WINDOW * options.rate)]):
            bucket.record(index % len(keys), result)

    try:
        before = (
            session_snapshot(options.proxy_metrics) if options.proxy_metrics else None
        )
    except CounterError as error:
        progress.start(options, len(keys))
        progress.emit("aborted", passed=False, metrics_error=f"initial_{error.reason}")
        raise
    with ThreadPoolExecutor(max_workers=options.workers) as pool:
        workers = prepare_workers(pool, options.workers, scheduler is not None)
        pending = {}
        cpu_start = time.process_time()
        start = progress.start(options, len(keys))
        try:
            for i in range(offered):
                due = start + i * SECOND // options.rate
                while (delay := due - time.monotonic_ns()) > 0:
                    time.sleep(delay / SECOND)
                # Check worker errors and reclaim only finished slots before
                # admission. Tally the batch after dispatch, before publishing
                # counts. Any overrun is charged to the next fixed arrival.
                ready = []
                try:
                    for future in tuple(pending):
                        if future.done():
                            result = future.result()
                            ready.append((pending.pop(future), result))
                    reason = None
                    lag = time.monotonic_ns() - due
                    if lag > 50_000_000:
                        reason = "scheduler_late"
                    elif len(pending) >= 2 * options.workers:
                        reason = "queue_full"
                    else:
                        pending[pool.submit(worker.run, i, due)] = i
                finally:
                    for index, result in ready:
                        record(index, result)
                arrivals.append(lag)
                wakeups.append(-delay)
                collection.append(lag + delay)
                if reason:
                    if reason not in misses:
                        misses[reason] = {
                            "index": i,
                            "late_ns": lag,
                            "wake_lag_ns": wakeups[-1],
                            "collection_ns": collection[-1],
                            "pending": len(pending),
                        }
                    total.outcomes[reason] += 1
                    intervals[i // (WINDOW * options.rate)].outcomes[reason] += 1
                # Account for this arrival before writing a checkpoint.
                progress.emit("running", len(pending))
            for future in progress.drain(pending):
                result = future.result()
                record(pending.pop(future), result)
            affinity = None
            if scheduler is not None:
                try:
                    affinity = measured_affinity(
                        scheduler, workers, progress.writer_tid, options.workers
                    )
                except (RuntimeError, OSError):
                    # All replies are in. A failed mask check invalidates
                    # the run without erasing those measurements.
                    affinity = None
        except BaseException as error:
            reason = (
                "certificate"
                if isinstance(error, ssl.SSLCertVerificationError)
                else "interrupted"
            )
            try:
                progress.emit("aborted", len(pending), passed=False, reason=reason)
            except Exception as failure:
                raise error from failure
            raise
    elapsed = (time.monotonic_ns() - start) / SECOND
    cpu = time.process_time() - cpu_start
    duration = max(elapsed, options.seconds)
    progress.emit("drained")
    progress.collect(wait=True)  # Persist client totals before the exporter scrape.
    report = total.report(detail=True)
    if affinity is not None:
        report["dispatch_affinity"] = affinity
    report.update(
        service=profile.SCHEMA,
        run_id=worker.run_id,
        tenants=len(keys),
        transport="TLS 1.3",
        scheduled_seconds=options.seconds,
        rate_per_second=options.rate,
        workers=options.workers,
        elapsed_seconds=round(elapsed, 6),
        client_cpu_seconds=round(cpu, 6),
        first_miss=misses,
        arrival_delay_ms=distribution(arrivals),
        arrival_delay_samples=len(arrivals),
        wake_lag_ms=distribution(wakeups),
        collection_ms=distribution(collection),
        thread_switch_ms=round(1000 * sys.getswitchinterval(), 6),
        attempted_commands_per_second=round(report["commands"] / duration, 3),
        verified_per_second=round(report["ok"] / duration, 3),
        verified_bytes_per_second=round(total.units / duration, 3),
        intervals=[
            {"start_second": WINDOW * i, **bucket.report()}
            for i, bucket in sorted(intervals.items())
        ],
    )
    passed = report["scheduled"] == report["ok"] == offered and len(
        total.tenants
    ) == len(keys)
    evidence = (
        route_evidence(options.proxy_metrics, before, report["commands"])
        if before
        else {}
    )
    # An external deployment can omit its exporter. Mark that case explicitly
    # even when every client workflow succeeds.
    evidence["metrics_verified"] = bool(before) and "metrics_error" not in evidence
    passed = passed and "metrics_error" not in evidence
    if scheduler is not None and affinity is None:
        evidence["affinity_error"] = "drain_verification_failed"
        passed = False
    progress.emit("final", passed=passed, **evidence)
    report.update(evidence)
    report["passed"] = passed
    return report


def route_evidence(port, before, commands):
    try:
        proxy, after = session_snapshot(port)
    except CounterError as error:
        return {"metrics_error": f"final_{error.reason}"}

    return route_counts(before, (proxy, after), commands)


def local(options):
    sys.path.insert(0, str(ROOT / "cluster"))
    sys.path.insert(0, str(ROOT / "tests"))
    from edge import proxy
    from lab import database
    from stack import LANGUAGES, LIMIT, Stack

    with database(profile.SCHEMA, LIMIT) as lab, ExitStack() as cleanup:
        app = Stack(lab, cleanup)
        private = lab.base / "credentials"
        provision(private, options.tenants)
        app.manifest = private / "manifest"
        app.probe = private / "probe.key"
        app.accounts = private / "accounts"
        for name in LANGUAGES:
            app.start_node(name)
        app.start_routing()
        with proxy(lab.base, app.front) as port:
            options.proxy_metrics = app.traffic
            endpoint = Endpoint("127.0.0.1", port, lab.base / "server.crt")
            return measure(options, endpoint, credentials(app.accounts))


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    setup = modes.add_parser("provision")
    setup.add_argument("--directory", type=Path, required=True)
    local_run = modes.add_parser("local")
    external = modes.add_parser("run")
    external.add_argument(
        "--isolate-dispatch",
        action="store_true",
        help="pin dispatch to Linux CPU 2 and workers and checkpoint writer to CPUs 0 and 1",
    )
    external.add_argument("--host", required=True)
    external.add_argument("--port", type=int, required=True)
    external.add_argument("--ca-file", type=Path, required=True)
    external.add_argument("--accounts", type=Path, required=True)
    external.add_argument(
        "--proxy-metrics", type=int, help="local HAProxy exporter port"
    )
    for mode in (setup, local_run):
        mode.add_argument("--tenants", type=int, required=True)
    for mode in (local_run, external):
        mode.add_argument("--seconds", type=int, required=True)
        mode.add_argument(
            "--rate", type=int, required=True, help="workflow starts per second"
        )
        mode.add_argument("--workers", type=int, default=16)
        mode.add_argument(
            "--checkpoint", type=Path, help="new private JSONL progress file"
        )
        mode.add_argument(
            "--checkpoint-stderr",
            action="store_true",
            help="mirror JSONL progress to stderr with a checkpoint prefix",
        )

    opts = parser.parse_args()
    try:
        if opts.mode == "provision":
            provision(opts.directory, opts.tenants)
            return 0
        if not (
            1 <= opts.workers <= 64
            and 1 <= opts.seconds <= 3600
            and 1 <= opts.rate <= 500
            and opts.rate * opts.seconds <= 250000
        ):
            parser.error(
                "use 1–64 workers, 1–3600 seconds, 1–500 workflows/s, at most 250,000 arrivals"
            )
        if opts.mode == "local":
            report = local(opts)
        else:
            if (
                opts.proxy_metrics is not None
                and not 1024 <= opts.proxy_metrics <= 65535
            ):
                parser.error("invalid proxy metrics port")
            endpoint = Endpoint(opts.host, opts.port, opts.ca_file)
            report = measure(opts, endpoint, credentials(opts.accounts))
        print(json.dumps(report, sort_keys=True), flush=True)
        return int(not report["passed"])
    except (OSError, ValueError, RuntimeError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    raise SystemExit(main())
