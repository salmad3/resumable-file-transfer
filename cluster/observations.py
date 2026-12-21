"""Bounded workload diagnostics. Keep database sampling off the client path."""

import json
import math
import os
import re
import select
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Barrier, Event

from fence import _position
from stack import LANGUAGES, metric, scrape, stop

# Measure query age explicitly. PostgreSQL does not expose the start time
# of a SyncRep wait through pg_stat_activity.
SAMPLE = """
SELECT json_build_object(
 'db_time', extract(epoch FROM clock_timestamp()),
 'sessions', count(*),
 'waiting', count(*) FILTER (WHERE wait_event='SyncRep'),
 'oldest_waiting_query_ms', max(extract(epoch FROM clock_timestamp()-query_start)*1000)
    FILTER (WHERE wait_event='SyncRep'),
 'replicas', (SELECT coalesce(json_agg(json_build_object(
    'state',state, 'sync',sync_state,
    'sent',sent_lsn, 'flush',flush_lsn, 'replay',replay_lsn,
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
WAL = ("sent", "flush", "replay")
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


def routes(port):
    status = metric(port, "status")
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
        or row.keys()
        != {"db_time", "sessions", "waiting", "oldest_waiting_query_ms", "replicas"}
        or not number(row["db_time"])
        or not row["db_time"]
        or not count(row["sessions"])
        or not count(row["waiting"])
        or row["waiting"] > row["sessions"]
        or not isinstance(row["replicas"], list)
    ):
        raise ValueError("invalid database sample")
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
        *WAL,
    }:
        raise ValueError("incomplete standby sample")
    if replica["state"] != "streaming" or replica["sync"] != "sync":
        return False
    if any(replica[key] is None for key in WAL):
        return False
    positions = tuple(_position(replica[key]) for key in WAL)
    # This phase keeps the same writer, standby and timeline throughout.
    if previous and len(previous["replicas"]) == 1:
        last = previous["replicas"][0]
        for field, position in zip(WAL, positions, strict=True):
            if last[field] is not None and position < _position(last[field]):
                return False
    sent, flush, replay = positions
    return (
        sent >= flush >= replay > 0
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
    count = errors = 0
    last = due = time.monotonic()
    gap = 0.0
    with path.open("x") as stream:
        while True:
            final = done.is_set()
            start = time.monotonic()
            gap = max(gap, start - last)
            last = start
            row = {"unix_time": time.time(), "late_ms": round((start - due) * 1000, 2)}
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
            print(json.dumps(row, allow_nan=False), file=stream, flush=True)
            count += 1
            if count == 1 and baseline is not None:
                baseline.wait()
            if final:
                return {
                    "samples": count,
                    "errors": errors,
                    "max_gap_s": round(max(gap, time.monotonic() - last), 3),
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


@contextmanager
def observe(folder, writer, app):
    summary = {}
    if folder is None:
        yield summary
        return
    done = Event()
    sources = {
        "replication": lambda: json.loads(
            writer.query(SAMPLE), object_pairs_hook=unique
        ),
        "probes": lambda: probes(app.metrics),
        "routes": lambda: routes(app.traffic),
        "host": lambda: {"load": os.getloadavg()},
    }
    with ThreadPoolExecutor(len(sources)) as pool:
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
