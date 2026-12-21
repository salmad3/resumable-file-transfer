"""Publish one PostgreSQL replication snapshot for node_exporter."""

import argparse
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PREFIX = "file_transfer_postgres"
HELP = {
    "up": "One for a successful collection with full statistics privileges.",
    "collected_timestamp_seconds": "Unix time of the latest collection attempt.",
    "primary": "One if this node is out of recovery.",
    "streaming_standbys": "Direct replication connections in streaming state.",
    "synchronous_standbys": "Streaming connections participating in synchronous replication.",
    "sync_waiters": "Database sessions awaiting synchronous replication.",
    "connection_headroom": "Estimated unreserved client connection slots remaining.",
    "replay_backlog_bytes": "WAL bytes behind the primary on its slowest synchronous standby.",
}

QUERY = """
WITH sessions AS (
    SELECT count(*) FILTER (WHERE wait_event = 'SyncRep') AS waiting,
           count(*) FILTER (WHERE backend_type = 'client backend') AS clients
    FROM pg_stat_activity
), replicas AS (
    SELECT count(*) AS streaming,
           count(*) FILTER (WHERE sync_state IN ('sync', 'quorum')) AS synchronous,
           count(replay_lsn) FILTER (WHERE sync_state IN ('sync', 'quorum')) AS reporting,
           min(replay_lsn) FILTER (WHERE sync_state IN ('sync', 'quorum')) AS oldest
    FROM pg_stat_replication WHERE state = 'streaming'
)
SELECT (NOT pg_is_in_recovery())::int, streaming, synchronous, waiting,
       greatest(0, current_setting('max_connections')::int
           - current_setting('superuser_reserved_connections')::int
           - coalesce(current_setting('reserved_connections', true)::int, 0)
           - clients),
       CASE WHEN NOT pg_is_in_recovery() AND reporting = synchronous AND reporting > 0
            THEN greatest(0, pg_wal_lsn_diff(pg_current_wal_lsn(), oldest))::bigint END
FROM sessions, replicas
WHERE pg_has_role(current_user, 'pg_read_all_stats', 'USAGE')
"""


def collect():
    host = os.getenv("PGHOST", "")
    port = os.getenv("PGPORT", "")
    if (
        not host.startswith("/")
        or "," in host
        or not port.isascii()
        or not port.isdecimal()
        or not 1 <= int(port) <= 65535
        or not os.getenv("PGUSER")
        or not os.getenv("PGDATABASE")
        or os.getenv("PGHOSTADDR")
        or os.getenv("PGSERVICE")
    ):
        raise ValueError("expected a single local database socket")

    env = dict(
        os.environ,
        PGAPPNAME=PREFIX,
        PGCONNECT_TIMEOUT="2",
        PGOPTIONS="-c search_path=pg_catalog -c statement_timeout=2000 -c lock_timeout=1000",
    )
    result = subprocess.run(
        ["psql", "-XAtqw", "-v", "ON_ERROR_STOP=1", "-c", QUERY],
        env=env,
        stdin=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        timeout=4,
        check=True,
    )
    return parse(result.stdout)


def parse(row):
    fields = row.removesuffix(b"\n").split(b"|")
    names = (
        "primary",
        "streaming_standbys",
        "synchronous_standbys",
        "sync_waiters",
        "connection_headroom",
        "replay_backlog_bytes",
    )
    snapshot = {}
    for name, raw in zip(names, fields, strict=True):
        if name == "replay_backlog_bytes" and raw == b"":
            continue
        if not raw.isdigit() or len(raw) > 20:
            raise ValueError("incomplete statistics")
        snapshot[name] = int(raw)
    if (
        snapshot["primary"] > 1
        or snapshot["synchronous_standbys"] > snapshot["streaming_standbys"]
    ):
        raise ValueError("inconsistent statistics")
    return snapshot


def publish(output, sample):
    # The textfile collector only discovers .prom files. A failed poll
    # replaces the previous snapshot instead of leaving a healthy value.
    with tempfile.NamedTemporaryFile(dir=output.parent, mode="w", delete=False) as tmp:
        path = Path(tmp.name)
        try:
            for name, value in sample.items():
                metric = f"{PREFIX}_{name}"
                tmp.write(
                    f"# HELP {metric} {HELP[name]}\n# TYPE {metric} gauge\n{metric} {value}\n"
                )
            tmp.close()
            path.replace(output)
        finally:
            path.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    output = parser.parse_args().output
    if output.suffix != ".prom":
        parser.error("output must end in .prom")
    try:
        sample = collect()
    except (ValueError, OSError, subprocess.SubprocessError):
        sample = {}
    up = bool(sample)
    try:
        publish(
            output,
            {"up": int(up), "collected_timestamp_seconds": int(time.time()), **sample},
        )
    except OSError:
        parser.error("cannot publish collector output")
    if not up:
        print("Database statistics unavailable.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
