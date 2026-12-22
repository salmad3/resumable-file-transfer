"""A disposable, socket-only PostgreSQL primary and two physical standbys."""

import os
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

SCHEMA = Path(__file__).with_name("schema.sql")
PORT = "5432"
# Give the WAL sender regular progress even during a long copy. The VM
# drills allow five seconds of silence, less than the default report interval.
STREAM_WAL = ("-X", "stream", "--status-interval=1")
ENV = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
ADMIN = dict(
    ENV,
    PGUSER="lab_admin",
    PGPORT=PORT,
    PGDATABASE="postgres",
    PGOPTIONS="-c synchronous_commit=local",
)


def wait_for(predicate, description, seconds=20):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.1)
    raise TimeoutError(description)


def check_access(schema, limit, query):
    """Check the actual API role, including its inherited table rights."""
    statement = f"SELECT result FROM {schema}.apply('tenant','actor',%d,'STAT ' || repeat('a', 64),'')"
    assert query(statement % limit) == "ERR IO"
    assert (
        query("SET synchronous_commit=remote_apply; " + statement % (limit + 1))
        == "ERR IO"
    )
    assert (
        query(
            "SELECT bool_or(has_table_privilege(current_user, c.oid, "
            "'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')) "
            f"FROM pg_class c WHERE c.relnamespace = '{schema}'::regnamespace AND c.relkind='r'"
        )
        == "f"
    )


class Node:
    def __init__(self, base, name, *, group_commit=False):
        self.group_commit = group_commit
        self.path = base / name
        self.name = name
        self.log = base / (name + ".log")
        self.env = dict(ADMIN, PGHOST=str(self.path))
        self.data = self.path / "data"
        self.path.mkdir(mode=0o700)

    def run(self, *args):
        subprocess.run(
            args, env=self.env, check=True, timeout=60, stdout=subprocess.DEVNULL
        )

    def query(self, statement, *, api=False, timeout=8):
        env = self.env if not api else dict(self.env, PGUSER="service")
        return subprocess.check_output(
            ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", statement],
            env=env,
            text=True,
            timeout=timeout,
        ).strip()

    def ctl(self, action, *options):
        self.run(
            "pg_ctl",
            "-D",
            self.data,
            "-l",
            self.log,
            "-w",
            "-t",
            "30",
            action,
            *options,
        )

    def start(self, source=None, downstream=""):
        if source:
            self.run(
                "pg_basebackup",
                "-h",
                source.path,
                "-D",
                self.data,
                *STREAM_WAL,
                "-c",
                "fast",
            )
            (self.data / "standby.signal").touch()
        else:
            self.run(
                "initdb",
                "-U",
                "lab_admin",
                "-A",
                "trust",
                "--no-locale",
                "-E",
                "UTF8",
                "-D",
                self.data,
            )
        # Override inherited backup settings. Never listen on TCP or connect
        # to a database outside this test's private temporary directory.
        with (self.data / "postgresql.conf").open("a") as f:
            f.write(f"""
listen_addresses = ''
unix_socket_directories = '{self.path}'
port = {PORT}
shared_buffers = '24MB'
max_connections = 125
wal_level = replica
wal_keep_size = '256MB'
hot_standby = on
synchronous_standby_names = '{downstream}'
wal_buffers = '8MB'
commit_delay = {4000 if self.group_commit else 0}
commit_siblings = {0 if self.group_commit else 5}
track_wal_io_timing = on
wal_receiver_status_interval = '1s'
wal_init_zero = {"off" if sys.platform == "darwin" else "on"}
wal_recycle = {"off" if sys.platform == "darwin" else "on"}
wal_retrieve_retry_interval = '250ms'
log_min_messages = warning
log_min_error_statement = panic
log_parameter_max_length_on_error = 0
""")
            if source:
                f.write(
                    f"primary_conninfo = 'host={source.path} port={PORT} user=lab_admin application_name={self.name}'\n"
                )
        self.ctl("start")

    def synchronous(self):
        return (
            self.query(
                "SELECT count(*) FROM pg_stat_replication WHERE state='streaming' AND sync_state='sync'"
            )
            == "1"
        )

    def close(self):
        if (self.data / "postmaster.pid").exists():
            self.ctl("stop", "-m", "immediate")


class Lab:
    def __init__(self, base, *, group_commit=False):
        self.base = base
        self.writer = base / "writer"
        self.a, self.b, self.c = [
            Node(base, name, group_commit=group_commit) for name in "abc"
        ]
        self.env = dict(
            ENV,
            PGHOST=str(self.writer),
            PGPORT=PORT,
            PGUSER="service",
            PGDATABASE="postgres",
        )

    def route(self, node):
        link = self.base / "next"
        link.symlink_to(node.path)
        link.replace(self.writer)

    def start(self, schema, limit):
        self.a.start(downstream="b")
        self.a.run("psql", "-Xq", "-v", "ON_ERROR_STOP=1", "-f", SCHEMA)
        self.a.query(
            f"INSERT INTO {schema}.policy(max_entries) VALUES ({limit}); "
            f"CREATE ROLE service LOGIN CONNECTION LIMIT 96 IN ROLE {schema}_api; "
            "CREATE ROLE observer LOGIN IN ROLE pg_read_all_stats;"
        )
        assert (
            self.a.query(
                f"SELECT has_table_privilege('service','{schema}.policy','SELECT')"
            )
            == "f"
        )
        self.b.start(self.a, "c")
        wait_for(self.a.synchronous, "no synchronous standby")
        self.c.start(self.b)
        wait_for(
            lambda: (
                self.b.query(
                    "SELECT count(*) FROM pg_stat_replication WHERE state='streaming'"
                )
                == "1"
            ),
            "cascading standby",
        )
        self.route(self.a)
        check_access(schema, limit, lambda sql: self.a.query(sql, api=True))

    def failover(self, while_fenced):
        # Only safe here because we can fence the old writer locally. A
        # network timeout never proves that an independent host has stopped.
        self.a.close()
        if (self.a.path / (".s.PGSQL." + PORT)).exists():
            raise RuntimeError("old writer still listening")
        while_fenced()
        self.b.ctl("promote")
        wait_for(self.b.synchronous, "new writer has no synchronous standby")
        self.route(self.b)


@contextmanager
def database(schema, limit, *, group_commit=False):
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
        lab = Lab(Path(tmp), group_commit=group_commit)
        try:
            lab.start(schema, limit)
            yield lab
        except BaseException:
            for node in [lab.a, lab.b, lab.c]:
                if node.log.exists():
                    for line in node.log.read_text().splitlines()[-12:]:
                        if "ERROR:" in line or "FATAL:" in line:
                            print(node.name, line, flush=True)
            raise
        finally:
            for node in (lab.c, lab.b, lab.a):
                node.close()
