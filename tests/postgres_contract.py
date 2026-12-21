"""Exercise replies around a real PostgreSQL synchronous commit boundary."""

import os
import secrets
import select
import socket
import subprocess
import sys
import tempfile
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

from support import TOKEN, Server

READ = "STAT " + "a" * 64
WRITE = "PUT " + "a" * 64 + " 3 0 3"
MALFORMED = "GET " + "a" * 64 + " 0 1"
WARNING = "STAT " + "c" * 64
PAYLOAD = b"\x00\xff\n"

# The stub isolates the transport from the production schema's replica
# health guard. Only the test operation writes and enters SyncRep.
SCHEMA = """
CREATE SCHEMA transfer;
CREATE TABLE attempts(id integer);
CREATE FUNCTION transfer.apply(text, text, integer, text, bytea)
RETURNS TABLE(result text, payload bytea) LANGUAGE plpgsql AS $$
BEGIN
    IF $1 LIKE 'budget%' AND $2 = 'alice' THEN
        PERFORM pg_advisory_xact_lock_shared(101);
        RETURN QUERY SELECT 'ERR MISSING'::text, ''::bytea;
        RETURN;
    END IF;
    IF $1 <> 'alpha' OR $2 <> 'alice' OR $3 <> 4 OR $5 IS NULL
        OR current_setting('synchronous_commit') <> 'remote_apply' THEN
        RAISE EXCEPTION 'invalid binding or session configuration';
    END IF;
    IF $4 = 'STAT ' || repeat('c', 64) THEN
        RAISE WARNING 'test warning';
        RAISE EXCEPTION 'test error';
    ELSIF $4 = 'GET ' || repeat('a', 64) || ' 0 1' THEN
        RETURN QUERY SELECT 'OK DATA 3'::text, ''::bytea;
    ELSIF $4 = 'STAT ' || repeat('a', 64) THEN
        RETURN QUERY SELECT 'ERR MISSING'::text, ''::bytea;
    ELSE
        IF $4 <> 'PUT ' || repeat('a', 64) || ' 3 0 3' OR $5 <> decode('00ff0a', 'hex') THEN
            RAISE EXCEPTION 'wrong command or payload';
        END IF;
        INSERT INTO attempts VALUES (1);
        RETURN QUERY SELECT 'OK DONE 3'::text, ''::bytea;
    END IF;
END $$;
"""

WAITING = "FROM pg_stat_activity WHERE wait_event = 'SyncRep'"


def sql(statement):
    return subprocess.check_output(
        ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", statement],
        timeout=5,
        text=True,
    ).strip()


@contextmanager
def database():
    # A fresh private socket directory. No listener or access to an
    # operator's database. Admin commands use local commits.
    with tempfile.TemporaryDirectory(dir="/tmp") as root:
        env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
        env.update(PGHOST=root, PGPORT="5432", PGDATABASE="postgres", PGUSER="contract")
        data = Path(root) / "data"
        with patch.dict(os.environ, env, clear=True):
            subprocess.run(
                [
                    "initdb",
                    "-D",
                    data,
                    "-U",
                    "contract",
                    "-A",
                    "trust",
                    "--no-sync",
                    "--no-locale",
                ],
                stdout=subprocess.DEVNULL,
                check=True,
                timeout=30,
            )
            with (data / "postgresql.conf").open("a") as conf:
                conf.write(f"""
listen_addresses = ''
port = 5432
unix_socket_directories = '{root}'
synchronous_commit = local
synchronous_standby_names = 'absent'
""")
            ctl = ["pg_ctl", "-D", data, "-w", "-t", "15"]
            subprocess.run(
                [*ctl, "-l", Path(root) / "postgres.log", "start"],
                stdout=subprocess.DEVNULL,
                check=True,
            )
            try:
                sql(SCHEMA)
                if int(sql("SHOW server_version_num")) >= 170000:
                    # A login warning predates any individual transaction.
                    sql("""
                        CREATE FUNCTION warn_login() RETURNS event_trigger
                        LANGUAGE plpgsql AS $$
                        BEGIN
                            IF current_setting('synchronous_commit') = 'remote_apply' THEN
                                RAISE WARNING 'test startup notice';
                            END IF;
                        END $$;
                        CREATE EVENT TRIGGER warn_login ON login EXECUTE FUNCTION warn_login();
                    """)
                yield
            finally:
                subprocess.run(
                    [*ctl, "-m", "immediate", "stop"],
                    stdout=subprocess.DEVNULL,
                    check=True,
                )


def delayed_write(server):
    # Spend part of the socket budget on framing. The adapter still needs
    # time to report a database timeout before the five-second deadline.
    with socket.create_connection(("127.0.0.1", server.port), timeout=7) as client:
        header = f"{TOKEN} {WRITE}\n".encode("ascii")
        client.sendall(header if PAYLOAD else header[:-1])
        time.sleep(0.8)
        client.sendall(PAYLOAD or b"\n")
        with client.makefile("rb") as reply:
            return reply.read(513)


def invalid_budgets(binary):
    server = Server(binary=binary)
    server.root = "@postgres"
    with server.tmp:
        for invalid in ("", "0", "3", "04", "33", "-1", "1x"):
            result = subprocess.run(
                [binary, "0", server.manifest, server.root, str(server.limit)],
                env=dict(os.environ, DB_SESSIONS=invalid),
                capture_output=True,
                timeout=5,
                check=False,
            )
            assert result.returncode > 0 and not result.stdout


def wait_for_readers(expected, calls):
    until = time.monotonic() + 2
    query = "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND NOT granted"
    while int(sql(query)) != expected:
        if any(f.done() for f in calls) or time.monotonic() >= until:
            raise AssertionError(f"expected {expected} blocked database sessions")
        time.sleep(0.01)


def budget(binary, workers):
    """Fill one tenant's allowance before saturating the database workers."""
    cap = workers // 4
    neighbors = workers - cap
    accounts = [
        (secrets.token_hex(32), f"budget{i}", "alice") for i in range(neighbors + 2)
    ]
    server = Server(binary=binary, accounts=accounts)
    server.root = "@postgres"
    with (
        patch.dict(os.environ, DB_SESSIONS=str(workers)),
        server,
        ThreadPoolExecutor(workers + cap + 1) as pool,
    ):
        with subprocess.Popen(
            ["psql", "-XAtqw", "-v", "ON_ERROR_STOP=1"],
            text=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        ) as gate:
            gate.stdin.write("SELECT pg_advisory_lock(101);\n")
            gate.stdin.flush()
            try:
                assert select.select([gate.stdout], [], [], 5)[0], "gate timed out"
                assert gate.stdout.readline() == "\n"
                owner = accounts[0][0]
                calls = [
                    pool.submit(server.request, READ, token=owner) for _ in range(cap)
                ]
                wait_for_readers(cap, calls)
                assert server.request(READ, token=owner) == b"ERR BUSY\n"

                calls.extend(
                    pool.submit(server.request, READ, token=token)
                    for token, _, _ in accounts[1:-1]
                )
                wait_for_readers(workers, calls)
                # A new tenant can fill its allowance while every worker
                # is blocked. Exactly one excess read must fail promptly.
                queued = [
                    pool.submit(server.request, READ, token=accounts[-1][0])
                    for _ in range(cap + 1)
                ]
                done, pending = wait(queued, timeout=1, return_when=FIRST_COMPLETED)
                assert len(done) == 1 and done.pop().result() == b"ERR BUSY\n"
                calls.extend(pending)
                time.sleep(0.1)
                wait_for_readers(workers, calls)
                # Count idle connections too. Exclude this query and
                # the single psql connection that owns the gate.
                sessions = sql("""
                    SELECT count(*) - 1 FROM pg_stat_activity
                    WHERE backend_type='client backend' AND pid <> pg_backend_pid()
                """)
                assert int(sessions) == workers
                assert len(calls) == workers + cap and not any(f.done() for f in calls)
            finally:
                gate.stdin.close()
                try:
                    assert gate.wait(timeout=4) == 0
                except subprocess.TimeoutExpired:
                    gate.kill()
                    raise
        for f in calls:
            assert f.result(timeout=5) == b"ERR MISSING\n"


def verify(binary):
    server = Server(binary=binary)
    server.root = "@postgres"
    with server, ThreadPoolExecutor(1) as pool:
        sql("TRUNCATE attempts")
        if server.request(MALFORMED) != b"ERR IO\n":
            raise AssertionError("incomplete reply escaped the adapter")
        if server.request(WARNING) != b"ERR IO\n":
            raise AssertionError("warning followed by SQL error did not fail closed")
        if server.request(READ) != b"ERR MISSING\n":
            raise AssertionError("warning leaked into the next command")
        for expected, action in enumerate(("cancel", "terminate", "timeout"), start=1):
            if action == "timeout":
                future = pool.submit(delayed_write, server)
            else:
                future = pool.submit(server.request, WRITE, PAYLOAD)
            until = time.monotonic() + 3
            while sql(f"SELECT count(*) {WAITING}") != "1":
                if future.done() or time.monotonic() >= until:
                    raise AssertionError("command did not reach synchronous commit")
                time.sleep(0.02)
            # Cancellation returns a warning after a local commit. Termination
            # drops the connection before ReadyForQuery. Neither permits an ACK.
            if action == "cancel":
                if sql(f"SELECT pg_cancel_backend(pid) {WAITING}") != "t":
                    raise AssertionError("could not interrupt synchronous commit")
            elif action == "terminate":
                if sql(f"SELECT pg_terminate_backend(pid) {WAITING}") != "t":
                    raise AssertionError("could not terminate backend")
            if future.result(timeout=6) != b"ERR IO\n":
                raise AssertionError(f"{action}: expected ERR IO before the deadline")
            # A timed-out client must disconnect without canceling the commit.
            if action == "timeout":
                # Waiting for the pending commit during local shutdown would
                # tie process lifetime to an unavailable replica.
                started = time.monotonic()
                server.stop()
                if time.monotonic() - started >= 5:
                    raise AssertionError("shutdown blocked on the replica")
                if sql(f"SELECT pg_cancel_backend(pid) {WAITING}") != "t":
                    raise AssertionError("client canceled a pending commit")
                server.start()
            # The backend may still hold its insertion lock after cancellation.
            observed = sql(
                "BEGIN; LOCK attempts IN SHARE MODE; SELECT count(*) FROM attempts; COMMIT"
            )
            if observed != str(expected):
                raise AssertionError("mutation missing or replayed")
            if server.request(READ) != b"ERR MISSING\n":
                raise AssertionError("server failed to recover")
    print(
        f"{Path(binary).name}: PostgreSQL commit cancellation, disconnect and timeout passed"
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    with database():
        for program in sys.argv[1:] or [
            f"build/{lang}-server-ha" for lang in ("c", "go", "rust")
        ]:
            invalid_budgets(program)
            for workers in (4, 8, 11):
                budget(program, workers)
            verify(program)
