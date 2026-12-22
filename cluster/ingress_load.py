"""Measure planned TLS ingress withdrawal on one host during a fleet run.

Removing a Unix listener name leaves connected calls intact. Local handoff
times include the wait for the next connect, with no DNS or health detection.
"""

import argparse
import ctypes
import json
import os
import socket
import subprocess
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack
from pathlib import Path
from threading import BrokenBarrierError, Condition

from fence import _position
from guests import require_space
from ingress import LANGUAGES, LIMIT, SCHEMA, boot, database
from lab import wait_for
from observations import PREFIX, complete, observe
from paired import Pair

# isort: split
import fleet
import population
from traffic import metric, session_snapshot


class ListenerRemoved(ConnectionError):
    """Only connect(2) can raise this, before TLS or application bytes."""


class LocalTLS(fleet.Endpoint):
    def __init__(self, stack):
        super().__init__("127.0.0.1", stack.app.front, stack.cert)
        self.path = stack.port

    def _connect(self, deadline):
        sock = socket.socket(socket.AF_UNIX)
        try:
            sock.settimeout(fleet.remaining(deadline))
            sock.connect(str(self.path))
            return sock
        except FileNotFoundError as exc:
            sock.close()
            raise ListenerRemoved from exc
        except BaseException:
            sock.close()
            raise


class Routing:
    """Keep using the original endpoint until a real connection attempt fails."""

    def __init__(self, primary, survivor):
        self.primary = self.current = primary
        self.survivor = survivor
        self.condition = Condition()
        self.pending = Counter()
        self.replies = Counter()
        self.misses = 0
        self.cut = self.detected = self.first_reply = None

    def exchange(self, packet, deadline):
        with self.condition:
            route = self.current
            self.pending[route] += 1
        try:
            attempt = time.monotonic_ns()
            try:
                reply = route.exchange(packet, deadline)
            except ListenerRemoved:
                with self.condition:
                    if route is not self.primary or self.cut is None:
                        raise
                    if not self.misses:
                        self.detected = time.monotonic()
                    self.misses += 1
                    self.current = self.survivor
                    self.pending[route] -= 1
                    route = self.survivor
                    self.pending[route] += 1
                # Charge the failed connect and switch to this command.
                lost_ns = time.monotonic_ns() - attempt
                reply = route.exchange(packet, deadline)
                connect, tls, io = reply.phases
                reply.phases = (connect + lost_ns, tls, io)
            with self.condition:
                self.replies[route] += 1
                if route is self.survivor and self.first_reply is None:
                    self.first_reply = time.monotonic()
            return reply
        finally:
            with self.condition:
                self.pending[route] -= 1
                self.condition.notify_all()

    def withdraw(self):
        with self.condition:
            # Only the name disappears. Already connected clients can finish.
            self.cut = time.monotonic()
            self.primary.path.unlink()
            if not self.condition.wait_for(
                lambda: self.first_reply is not None and not self.pending[self.primary],
                timeout=6,
            ):
                raise RuntimeError("handoff failed or primary did not drain")

    def rejoin(self, replacement):
        with self.condition:
            if self.current is not self.survivor or self.pending[self.primary]:
                raise RuntimeError("original ingress still active")
            self.current = replacement


class IngressBaselineError(BrokenBarrierError):
    def __init__(self, label):
        super().__init__("observation baseline timed out")
        self.ingress = label


def record_timeout(folder, error):
    if isinstance(error, fleet.WorkerStartupError):
        stage = "worker_start"
    elif isinstance(error, BrokenBarrierError):
        stage = "observation_baseline"
    else:
        return
    record = {"passed": False, "timeout_stage": stage}
    if isinstance(error, IngressBaselineError):
        record["ingress"] = error.ingress
    with (folder / "failure.json").open("x") as output:
        json.dump(record, output)


class Ingress:
    def __init__(self, lab, resources, options, label):
        self.stack = boot(
            lab, label, resources, fleet_dir=lab.base / "fleet", unix=True
        )
        self.client = LocalTLS(self.stack)
        self.app = self.stack.app
        self.proxy = self.app.proxy
        if label == "primary":
            # Directory residents predate the fault. Keep their claims out
            # of all timed counters. File tenants start empty.
            self.roster = population.prepare(self.app, self.app.accounts)
        folder = options.evidence / label
        folder.mkdir(mode=0o700)
        self.watch = resources.enter_context(ExitStack())
        try:
            self.samples = self.watch.enter_context(
                observe(folder, lab.a, self.app, storage="native")
            )
        except BrokenBarrierError as error:
            raise IngressBaselineError(label) from error
        self.before = session_snapshot(self.app.traffic)
        if self.before[0] != PREFIX:
            raise RuntimeError("unexpected proxy in ingress evidence")
        self.start = time.monotonic()

    def finish(self, routing):
        # No more client calls on this ingress. Keep its monitor and exporter
        # running until their final samples are on disk.
        duration = time.monotonic() - self.start
        self.watch.close()
        commands = routing.replies[self.client]
        counters = fleet.route_evidence(self.app.traffic, self.before, commands)
        # The process handle pins this exporter even if the kernel reuses
        # the port and a replacement reports the same proxy label.
        idle = metric(self.app.traffic, "current_sessions")
        if self.app.proxy is not self.proxy or self.proxy.poll() is not None:
            raise RuntimeError("original proxy no longer running")
        if idle != dict.fromkeys(LANGUAGES, 0):
            raise RuntimeError("cannot confirm drained proxy")
        return {
            "proxy": self.before[0],
            "exporter_port": self.app.traffic,
            "sessions_after_drain": idle,
            "commands": commands,
            "observations": self.samples,
            "sampled_seconds": round(duration, 6),
            "passed": complete(self.samples, duration)
            and "metrics_error" not in counters,
            **counters,
        }


def reconcile(report, phases, baseline, before, after):
    totals = Counter()
    for phase in phases.values():
        totals.update(phase.get("routed_sessions", {}))
    report["ingresses"] = phases
    report["routed_sessions"] = dict(totals)
    # The two intermediate samples bracket the interval with one live stack.
    # Require both to fall inside its independently verified lifetime totals.
    report["survivor_only_sessions"] = {
        name: after[1][name] - before[1][name] for name in LANGUAGES
    }
    report["metrics_verified"] = (
        phases.keys() == {"primary", "survivor", "replacement"}
        and len({phase["exporter_port"] for phase in phases.values()}) == 3
        and all(
            phase["passed"] and "metrics_error" not in phase
            for phase in phases.values()
        )
        and sum(totals.values()) == report["commands"]
        and baseline[0] == before[0] == after[0] == PREFIX
        and all(
            baseline[1][name]
            <= before[1][name]
            < after[1][name]
            <= baseline[1][name] + phases["survivor"]["routed_sessions"][name]
            for name in LANGUAGES
        )
    )
    report["passed"] = (
        report["passed"]
        and report["metrics_verified"]
        and report.get("timed_replies") == report["commands"]
    )


def until(job, instant):
    done, _ = wait([job], timeout=max(0, instant - time.monotonic()))
    if done:
        job.result()
        raise RuntimeError("traffic ended before the transition")


def configure_dispatcher():
    # This thread exists only for the duration of the timed client. Request
    # normal foreground scheduling on Darwin, leaving the services and the
    # machine's power policy untouched. The 50 ms check still covers every slot.
    if sys.platform != "darwin":
        return "default"
    set_qos = ctypes.CDLL(None).pthread_set_qos_class_self_np
    set_qos.argtypes = [ctypes.c_uint, ctypes.c_int]
    set_qos.restype = ctypes.c_int
    error = set_qos(0x19, 0)  # QOS_CLASS_USER_INITIATED from sys/qos.h
    if error:
        raise OSError(error, os.strerror(error))
    return "user_initiated"


def schedule(options, routing, keys):
    qos = configure_dispatcher()
    start = time.monotonic()
    report = fleet.measure(options, routing, keys)
    end = time.monotonic()
    report["dispatcher_qos"] = qos
    # Keep client totals even if the controller fails during teardown.
    with (options.evidence / "client.json").open("x") as output:
        json.dump(report, output, sort_keys=True)
    return report, (start, end)


def exercise(options, lab, resources, primary, survivor, keys):
    routing = Routing(primary.client, survivor.client)
    phases = {}
    with ThreadPoolExecutor(1) as controller:
        origin = time.monotonic()
        job = controller.submit(schedule, options, routing, keys)
        until(job, origin + options.seconds * 0.20)
        routing.withdraw()
        phases["primary"] = primary.finish(routing)
        primary.stack.runtime.close()
        retired = primary.app
        if any(
            p.poll() is None
            for p in (
                retired.proxy,
                retired.monitor,
                retired.refusal,
                *retired.backends.values(),
            )
        ):
            raise RuntimeError("original stack still running")

        exporter = survivor.app.traffic
        before = session_snapshot(exporter)
        offline = time.monotonic()
        until(job, origin + options.seconds * 0.65)
        restart = time.monotonic()
        after = session_snapshot(exporter)
        replacement = Ingress(lab, resources, options, "replacement")
        routing.rejoin(replacement.client)
        rejoined = time.monotonic()
        report, (start, end) = job.result()
    phases["survivor"] = survivor.finish(routing)
    phases["replacement"] = replacement.finish(routing)
    reconcile(report, phases, survivor.before, before, after)
    report["handoff"] = {
        "mode": "planned_unix_listener_withdrawal",
        "withdrawal_s": round(routing.cut - start, 6),
        "missing_listener_connects": routing.misses,
        "first_missing_connect_ms": round(1000 * (routing.detected - routing.cut), 3),
        "first_survivor_reply_ms": round(1000 * (routing.first_reply - routing.cut), 3),
        "primary_stopped_s": round(offline - start, 6),
        "survivor_only_s": round(restart - offline, 6),
        "rebuild_started_s": round(restart - start, 6),
        "rejoined_s": round(rejoined - start, 6),
    }
    distinct = {r.stack.cert.read_bytes() for r in (primary, survivor, replacement)}
    if len(distinct) != 3 or not valid_timing(
        routing, start, options.seconds, offline, restart, rejoined
    ):
        report["passed"] = False
    return report, (start, end)


def valid_timing(routing, start, seconds, offline, restart, rejoined):
    return (
        routing.misses > 0
        and start < routing.cut <= routing.detected <= routing.first_reply <= offline
        and offline < restart < rejoined < start + seconds
        and restart - offline >= seconds * 0.30
    )


def audit_standby(lab, report, roster):
    try:
        report["database"] = {
            name: lab.a.query(f"SHOW {name}")
            for name in (
                "server_version",
                "wal_buffers",
                "commit_delay",
                "commit_siblings",
                "wal_segment_size",
                "wal_init_zero",
                "wal_recycle",
                "wal_sync_method",
                "wal_receiver_status_interval",
                "fsync",
                "full_page_writes",
            )
        }
        if report["passed"]:
            # Both paired clients have drained. Read the independent standby
            # while the original writer is still live.
            if (
                not lab.a.synchronous()
                or lab.b.query("SELECT pg_is_in_recovery()") != "t"
            ):
                raise RuntimeError("missing synchronous standby for inventory")
            target = _position(lab.a.query("SELECT pg_current_wal_lsn()"))
            assert target > 0
            wait_for(
                lambda: (
                    _position(lab.b.query("SELECT pg_last_wal_replay_lsn()")) >= target
                ),
                "standby replay behind writer",
            )
            report["standby"] = population.inventory(lab.b, report, roster)
            rows = lab.b.query(population.DIGESTS, timeout=130).splitlines()
            population.verify_digests(rows, report)
            report["standby"]["matched_digests"] = len(rows)
    except (
        AssertionError,
        ValueError,
        RuntimeError,
        OSError,
        subprocess.SubprocessError,
    ) as error:
        report.update(passed=False, standby={"audit_error": type(error).__name__})


def run(options):
    # Three local copies of the data plus WAL and temporary files.
    require_space("/tmp", 8 if SCHEMA == "transfer" else 2)
    with database(SCHEMA, LIMIT, group_commit=True) as lab, ExitStack() as resources:
        private = lab.base / "fleet"
        fleet.provision(private, options.tenants)
        keys = fleet.credentials(private / "accounts")
        primary = Ingress(lab, resources, options, "primary")
        survivor = Ingress(lab, resources, options, "survivor")

        def trial(opts):
            return exercise(opts, lab, resources, primary, survivor, keys)

        if options.pair:
            report = options.pair.concurrent(options, trial)
        else:
            report, _ = trial(options)
        audit_standby(lab, report, primary.roster)
        return report


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=300)
    parser.add_argument("--rate", type=int, default=40)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--tenants", type=int, default=10000)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--pair", type=Path, help="fresh private directory shared by both services"
    )
    mode.add_argument(
        "--evidence", type=Path, help="new private directory for this service"
    )
    options = parser.parse_args()
    if not (
        12 <= options.seconds <= 1800
        and 1 <= options.rate <= 500
        and 1 <= options.workers <= 64
        and 2 <= options.tenants <= fleet.MAX_TENANTS
        and options.tenants
        <= options.seconds * options.rate
        <= min(250000, options.tenants * (fleet.profile.MAX_PER_TENANT or 250000))
    ):
        parser.error("invalid duration, rate, worker count or tenant coverage")
    if (
        SCHEMA == "transfer"
        and sum(
            fleet.profile.size(i, options.tenants)
            for i in range(options.seconds * options.rate)
        )
        > 2**30
    ):
        parser.error("use at most 1 GiB of scheduled uploads in the local drill")
    if options.pair:
        info = options.pair.stat()
        if info.st_mode & 0o077 or info.st_uid != os.getuid():
            parser.error("use a private pair directory owned by the current user")
        options.pair = Pair(options.pair, SCHEMA, scenario="ingress")
        options.evidence = options.pair.local
    else:
        options.evidence.mkdir(mode=0o700)
    options.checkpoint = options.evidence / "checkpoints.jsonl"
    options.proxy_metrics = None  # Each independent exporter is reconciled separately.
    try:
        report = {"workload": run(options)}
        if options.pair:
            options.pair.finish(report)
        with (options.evidence / "result.json").open("x") as output:
            json.dump(report, output, sort_keys=True)
    except BaseException as exc:
        if options.pair:
            (options.pair.local / "failed").touch()
        record_timeout(options.evidence, exc)
        raise
    print(json.dumps(report, sort_keys=True))
    return int(
        not report["workload"]["passed"] or not report.get("pair_completed", True)
    )


if __name__ == "__main__":
    raise SystemExit(main())
