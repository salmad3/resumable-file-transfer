"""Exercise replies around a real PostgreSQL synchronous commit boundary."""

import os
import socket
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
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
    with database():
        for program in sys.argv[1:] or [
            f"build/{lang}-server-ha" for lang in ("c", "go", "rust")
        ]:
            verify(program)
