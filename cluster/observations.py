"""Bounded workload diagnostics. Keep database sampling off the client path."""

import json
import math
import os
import re
import select
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
from itertools import pairwise
from threading import Barrier, Event

from fence import _position
from stack import LANGUAGES, metric, scrape, stop

# Measure query age explicitly. PostgreSQL does not expose the start time
# of a SyncRep wait through pg_stat_activity.
# The Debian lab runs PostgreSQL 17. Capture writer costs in the same
# statement as replication state, keeping the sampler off the request path.
STORAGE_TABLES = """
WITH objects AS (
    SELECT oid, reltoastrelid AS toast FROM pg_class
    WHERE oid IN ('transfer.object'::regclass, 'transfer.page'::regclass)
), vacuum AS (
    SELECT relid FROM pg_stat_progress_vacuum WHERE datname = current_database()
)
"""
NATIVE_FIELDS = """
 'storage', (SELECT json_build_object(
    'wal_bytes', wal_bytes, 'wal_fpi', wal_fpi, 'wal_buffers_full', wal_buffers_full
  ) FROM pg_stat_wal),
"""
NATIVE_COUNTS = {"wal_bytes", "wal_fpi", "wal_buffers_full"}
STORAGE_FIELDS = """
 'storage', (SELECT json_build_object(
    'wal_bytes', wal_bytes, 'wal_fpi', wal_fpi,
    'wal_write', wal_write, 'wal_sync', wal_sync,
    'wal_write_ms', wal_write_time, 'wal_sync_ms', wal_sync_time,
    'wal_buffers_full', wal_buffers_full,
    'checkpoints_timed', num_timed, 'checkpoints_requested', num_requested,
    'vacuum_active', (SELECT count(*) FROM vacuum WHERE relid IN (SELECT oid FROM objects)),
    'toast_vacuum_active', (SELECT count(*) FROM vacuum WHERE relid IN (SELECT toast FROM objects)),
    'autovacuum_count', (SELECT sum(pg_stat_get_autovacuum_count(oid)) FROM objects),
    'toast_autovacuum_count', (SELECT sum(pg_stat_get_autovacuum_count(toast)) FROM objects),
    'dead_tuples', (SELECT sum(pg_stat_get_dead_tuples(oid)) FROM objects),
    'toast_dead_tuples', (SELECT sum(pg_stat_get_dead_tuples(toast)) FROM objects)
   ) FROM pg_stat_wal CROSS JOIN pg_stat_checkpointer),
"""
SAMPLE = """
SELECT json_build_object(
 'db_time', extract(epoch FROM clock_timestamp()),
 'sessions', count(*),
 'waiting', count(*) FILTER (WHERE wait_event='SyncRep'),
 'wal_io_waiters', count(*) FILTER (WHERE wait_event_type='IO' AND wait_event ILIKE 'wal%'),
 'wal_lwlock_waiters', count(*) FILTER (WHERE wait_event_type='LWLock' AND wait_event ILIKE 'wal%'),
 'lock_waiters', count(*) FILTER (WHERE wait_event_type='Lock'),
 'oldest_waiting_query_ms', max(extract(epoch FROM clock_timestamp()-query_start)*1000)
    FILTER (WHERE wait_event='SyncRep'),
{storage}
 'replicas', (SELECT coalesce(json_agg(json_build_object(
    'state',state, 'sync',sync_state,
    'sent',sent_lsn, 'write',write_lsn, 'flush',flush_lsn, 'replay',replay_lsn,
    'lag_bytes',pg_wal_lsn_diff(sent_lsn,replay_lsn)
   )), '[]'::json) FROM pg_stat_replication)
) FROM pg_stat_activity WHERE usename='service';
"""
PREFIX = "file_transfer"
PROBE = re.compile(
    rf'{PREFIX}_(\w+)\{{backend="(c|go|rust)"(?:,result="(\w+)")?\}} '
    r"([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)"
)
RESULTS = {"success", "timeout", "transport", "reply"}
COUNTERS = RESULTS | {"probe_late_replies_total"}
FAILURES = COUNTERS - {"success"}
LAST_SUCCESS = "probe_last_success_timestamp_seconds"
LEGACY_WAL = ("sent", "flush", "replay")
WAL = ("sent", "write", "flush", "replay")
WAIT_COUNTS = {"wal_io_waiters", "wal_lwlock_waiters", "lock_waiters"}
DATABASE_FIELDS = {
    "db_time",
    "sessions",
    "waiting",
    "oldest_waiting_query_ms",
    "replicas",
}
STORAGE_TIMES = {"wal_write_ms", "wal_sync_ms"}
STORAGE_COUNTS = {
    "wal_bytes",
    "wal_fpi",
    "wal_write",
    "wal_sync",
    "wal_buffers_full",
    "checkpoints_timed",
    "checkpoints_requested",
    "vacuum_active",
    "toast_vacuum_active",
    "autovacuum_count",
    "toast_autovacuum_count",
    "dead_tuples",
    "toast_dead_tuples",
}
CUMULATIVE = (STORAGE_COUNTS | STORAGE_TIMES) - {
    "vacuum_active",
    "toast_vacuum_active",
    "dead_tuples",
    "toast_dead_tuples",
}
FIELDS = COUNTERS | {
    "backend_ready",
    "probe_start_delay_seconds",
    "probe_duration_seconds",
    LAST_SUCCESS,
}


def probes(port):
    code, body = scrape(port)
    if code != 200:
        raise ValueError("monitor unavailable")
    rows = {lang: {} for lang in LANGUAGES}
    for line in body.splitlines():
        if not line or line.startswith("#"):
            continue
        match = PROBE.fullmatch(line)
        if not match:
            raise ValueError("unexpected monitor series")
        key, lang, kind, value = match.groups()
        if key == "probes_total" and kind in RESULTS:
            key = kind
        elif kind or key not in FIELDS or key in RESULTS:
            raise ValueError("unexpected monitor labels")
        if key in rows[lang]:
            raise ValueError("duplicate monitor series")
        rows[lang][key] = int(value) if key in COUNTERS else float(value)
    if any(row.keys() != FIELDS for row in rows.values()):
        raise ValueError("incomplete monitor counters")
    return rows


def routes(app):
    # HAProxy's no-check backup status cannot prove this process is alive.
    if app.refusal.poll() is not None:
        raise RuntimeError("refusal listener exited")
    app.check_refusal()
    status = metric(app.traffic, "status")
    if status.keys() != set(LANGUAGES):
        raise ValueError("incomplete backend status")
    return status


def unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate database field")
    return result


def number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def count(value):
    # Older recordings stored integral counters as floats.
    return number(value) and value == int(value)


def ready(row, now, previous):
    if (
        row.keys() != FIELDS
        or not all(map(number, row.values()))
        or row["backend_ready"] not in (0, 1)
        or any(not count(row[key]) for key in COUNTERS)
        or row["probe_late_replies_total"] > row["timeout"]
    ):
        raise ValueError("invalid readiness counters")
    # The monitor runs on the controller. Use its one-second deadline and
    # 2.5-second freshness bound even if a stale exporter reports ready.
    if (
        not row["backend_ready"]
        or not row["success"]
        or not 0 <= now - row[LAST_SUCCESS] < 2.5
        or row["probe_duration_seconds"] > 1
    ):
        return False
    # The preceding partition deliberately failed probes. Only changes
    # after the baseline belong to this workload, including failures that
    # recovered between two scrapes.
    if previous is None:
        return True
    if any(row[key] != previous[key] for key in FAILURES):
        return False
    if row["success"] == previous["success"]:
        return row[LAST_SUCCESS] == previous[LAST_SUCCESS]
    return (
        row["success"] > previous["success"]
        and row[LAST_SUCCESS] > previous[LAST_SUCCESS]
    )


def synchronous(row, previous):
    if (
        not isinstance(row, dict)
        or row.keys() - {"storage"}
        not in (DATABASE_FIELDS, DATABASE_FIELDS | WAIT_COUNTS)
        or not number(row["db_time"])
        or not row["db_time"]
        or not count(row["sessions"])
        or not count(row["waiting"])
        or row["waiting"] > row["sessions"]
        or not isinstance(row["replicas"], list)
    ):
        raise ValueError("invalid database sample")
    # Older recordings lack both the extra wait counts and write_lsn.
    if previous is not None and row.keys() != previous.keys():
        raise ValueError("database sample format changed")
    wal = LEGACY_WAL
    if WAIT_COUNTS.issubset(row):
        wal = WAL
        # A backend can report at most one wait event in this snapshot.
        if any(type(row[k]) is not int or row[k] < 0 for k in WAIT_COUNTS) or (
            row["waiting"] + sum(row[k] for k in WAIT_COUNTS) > row["sessions"]
        ):
            raise ValueError("invalid service wait counts")
    if "storage" in row:
        storage = row["storage"]
        if (
            not isinstance(storage, dict)
            or storage.keys() not in (NATIVE_COUNTS, STORAGE_COUNTS | STORAGE_TIMES)
            or any(not count(storage[key]) for key in STORAGE_COUNTS & storage.keys())
            or any(not number(storage[key]) for key in STORAGE_TIMES & storage.keys())
        ):
            raise ValueError("invalid storage counters")
        if previous and previous["storage"].keys() != storage.keys():
            raise ValueError("storage sample format changed")
        if previous and any(
            storage[k] < previous["storage"][k] for k in CUMULATIVE & storage.keys()
        ):
            raise ValueError("storage counters regressed")
    age = row["oldest_waiting_query_ms"]
    if (row["waiting"] and not number(age)) or (not row["waiting"] and age is not None):
        raise ValueError("inconsistent wait age")
    if (
        not row["sessions"]
        or len(row["replicas"]) != 1
        or (previous and row["db_time"] <= previous["db_time"])
    ):
        return False
    replica = row["replicas"][0]
    if not isinstance(replica, dict) or replica.keys() != {
        "state",
        "sync",
        "lag_bytes",
        *wal,
    }:
        raise ValueError("incomplete standby sample")
    if replica["state"] != "streaming" or replica["sync"] != "sync":
        return False
    if any(replica[key] is None for key in wal):
        return False
    positions = tuple(_position(replica[key]) for key in wal)
    # This phase keeps the same writer, standby and timeline throughout.
    if previous and len(previous["replicas"]) == 1:
        last = previous["replicas"][0]
        for field, position in zip(wal, positions, strict=True):
            if last[field] is not None and position < _position(last[field]):
                return False
    sent, replay = positions[0], positions[-1]
    return (
        replay > 0
        and all(a >= b for a, b in pairwise(positions))
        and count(replica["lag_bytes"])
        and replica["lag_bytes"] == sent - replay
    )


def healthy(source, value, now, previous=None):
    if source == "replication":
        return synchronous(value, previous)
    if source == "host":
        return len(value["load"]) == 3 and all(map(number, value["load"]))
    if value.keys() != set(LANGUAGES):
        raise ValueError("missing backend")
    if source == "routes":
        return all(number(up) and up == 1 for up in value.values())
    if source == "probes":
        return all(
            ready(row, now, previous and previous[lang]) for lang, row in value.items()
        )
    raise ValueError("unknown source")


def record(path, read, done, source=None, baseline=None):
    previous = None
    previous_write_ms = None
    max_write_ms = 0.0
    count = errors = 0
    last = due = time.monotonic()
    gap = 0.0
    with path.open("x") as stream:
        while True:
            final = done.is_set()
            start = time.monotonic()
            gap = max(gap, start - last)
            last = start
            row = {
                "unix_time": time.time(),
                "monotonic": start,
                "late_ms": round((start - due) * 1000, 2),
                "previous_write_ms": previous_write_ms,
            }
            try:
                value = read()
                ok = source is None or healthy(source, value, time.time(), previous)
                # Check serializability before attaching the sample so a
                # nonfinite observation cannot abort the other recorders.
                json.dumps(value, allow_nan=False)
                row["value"] = value
                if not ok:
                    row["error"] = "Unhealthy"
                previous = value
            except Exception as error:
                # Never log query text, command arguments or credentials.
                row["error"] = type(error).__name__
            if "error" in row:
                errors += 1
            row["duration_ms"] = round((time.monotonic() - start) * 1000, 2)
            # Report the write and flush on the next row so the measurement
            # needs no second write. The maximum includes the final flush.
            line = json.dumps(row, allow_nan=False)
            write_start = time.monotonic()
            print(line, file=stream, flush=True)
            previous_write_ms = round((time.monotonic() - write_start) * 1000, 2)
            max_write_ms = max(max_write_ms, previous_write_ms)
            count += 1
            if count == 1 and baseline is not None:
                baseline.wait()
            if final:
                return {
                    "samples": count,
                    "errors": errors,
                    "max_gap_s": max(gap, time.monotonic() - last),
                    "max_write_ms": max_write_ms,
                }
            due = max(due + 1, time.monotonic() + 0.1)
            # Take a final reading after the client drains, even if an
            # earlier scrape was still running when the client exited.
            if done.wait(max(0, due - time.monotonic())):
                due = time.monotonic()


def complete(samples, seconds):
    return samples.keys() == {"routes", "probes", "host", "replication"} and all(
        row["errors"] == 0
        and row["samples"] >= seconds - 1
        and 0 <= row["max_gap_s"] <= 2.5
        for row in samples.values()
    )


def read_sample(pipe, seconds):
    # The sampler sends one fixed query and expects one compact JSON row.
    # A timeout or partial response invalidates this session.
    limit = time.monotonic() + seconds
    data = bytearray()
    while len(data) < 8192:
        remaining = limit - time.monotonic()
        if remaining <= 0 or not select.select([pipe], [], [], remaining)[0]:
            raise TimeoutError("database sample timed out")
        block = os.read(pipe.fileno(), 8192 - len(data))
        if not block:
            raise EOFError("database sampler disconnected")
        data.extend(block)
        if b"\n" in block:
            if not data.endswith(b"\n") or data.count(b"\n") != 1:
                raise ValueError("ambiguous database sample")
            return bytes(data)
    raise ValueError("oversized database sample")


@contextmanager
def fixed_writer_sampler(writer, *, guest):
    # Use the same administrative connection for each sample. psql
    # autocommit obtains a fresh statistics snapshot on every statement.
    args = ["psql", "-XAtqw", "-v", "ON_ERROR_STOP=1"]
    if guest:
        args = [*writer.guest.ssh(), writer.command("exec " + " ".join(args))]
    with ExitStack() as session:
        proc = None
        connections = 0

        def query(sql):
            nonlocal proc, connections
            if guest:
                writer.check_identity()
            if proc is None:
                proc = session.enter_context(
                    subprocess.Popen(
                        args,
                        env=None if guest else writer.env,
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.DEVNULL,
                    )
                )
                session.callback(stop, proc)
                connections += 1
                query.reopens = connections - 1
            try:
                if proc.poll() is not None:
                    raise RuntimeError("database sampler exited")
                proc.stdin.write(sql.encode() + b"\n")
                proc.stdin.flush()
                return read_sample(proc.stdout, 2.5)
            except Exception:
                # Fail this sample. Reconnect at the next scheduled request
                # so a stale reply cannot fill a later gap in the record.
                proc = None
                session.close()
                raise

        query.reopens = 0
        yield query


@contextmanager
def observe(folder, writer, app, *, storage=None):
    summary = {}
    if folder is None:
        yield summary
        return
    # The local drills use PostgreSQL 16 or 18. Only the dedicated
    # PostgreSQL 17 guest exposes this combination of WAL timing views.
    fields, required = {
        None: ("", None),
        "guest": (STORAGE_FIELDS, STORAGE_COUNTS | STORAGE_TIMES),
        "native": (NATIVE_FIELDS, NATIVE_COUNTS),
    }[storage]
    guest = storage == "guest"
    query = (STORAGE_TABLES if guest else "") + SAMPLE.format(storage=fields)
    done = Event()
    # A writer-loss diagnostic follows the promoted node on each query.
    # During a fixed-writer trial, keep one session per independent monitor.
    connection = (
        fixed_writer_sampler(writer, guest=guest)
        if storage
        else nullcontext(writer.query)
    )
    with connection as execute, ThreadPoolExecutor(4) as pool:

        def replication():
            row = json.loads(execute(query), object_pairs_hook=unique)
            if not WAIT_COUNTS.issubset(row):
                raise ValueError("missing service wait counts")
            if required and row.get("storage", {}).keys() != required:
                raise ValueError("missing storage counters")
            return row

        sources = {
            "replication": replication,
            "probes": lambda: probes(app.metrics),
            "routes": lambda: routes(app),
            "host": lambda: {"load": os.getloadavg()},
        }
        # Establish every counter baseline before the first command.
        baseline = Barrier(len(sources) + 1, timeout=2.5)
        tasks = {
            key: pool.submit(
                record, folder / (key + ".jsonl"), read, done, key, baseline
            )
            for key, read in sources.items()
        }
        try:
            baseline.wait()
            yield summary
        finally:
            done.set()
            for key, task in tasks.items():
                summary[key] = task.result()
            if storage:
                summary["replication"]["reopens"] = execute.reopens


@contextmanager
def reverse(guest, source, target):
    """One SSH transport per forward. Remote command starts after bind."""
    args = guest.ssh(
        "-o", "ExitOnForwardFailure=yes", "-R", f"127.0.0.1:{source}:{target}"
    )
    with subprocess.Popen(
        [*args, "echo READY; exec cat >/dev/null"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as proc:
        try:
            if (
                not select.select([proc.stdout], [], [], 10)[0]
                or proc.stdout.readline() != b"READY\n"
            ):
                raise RuntimeError("reverse tunnel failed to bind")
            yield
            if proc.poll() is not None:
                raise RuntimeError("reverse tunnel exited during workload")
        finally:
            stop(proc)
