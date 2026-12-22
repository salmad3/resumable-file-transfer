"""Provision one private PostgreSQL chain on disposable, independently managed guests."""

import re
import secrets
import shlex
import subprocess
from ipaddress import IPv4Address

from fence import Plan, Refused, Replica, _position
from lab import SCHEMA as SCHEMA_FILE
from lab import STREAM_WAL, check_access, wait_for
from scenario import SCHEMA
from stack import LIMIT

DATA = "/var/lib/postgresql/drill"
BIN = "/usr/lib/postgresql/17/bin"

BACKUP_WAL = shlex.join((*STREAM_WAL, "--verbose"))


def backup_log_offset(source):
    # A reused sender PID can match an earlier backup. Record the byte
    # boundary before the copy, without making log access a prerequisite.
    try:
        size = source.run('wc -c < "$PGDATA.log"', timeout=2)
    except (OSError, subprocess.SubprocessError, Refused, UnicodeError):
        return None
    if isinstance(size, str) and re.fullmatch(r"[0-9]{1,18}", size):
        return int(size)
    return None


def sender_timed_out(source, text, offset):
    # The server logs a replication timeout but closes the connection without
    # sending the reason. Its temporary slot identifies this backup's sender.
    slots = re.findall(
        r'^pg_basebackup: created temporary replication slot "pg_basebackup_([1-9][0-9]{0,9})"$',
        text,
        re.MULTILINE,
    )
    if source is None or offset is None or len(slots) != 1:
        return False
    marker = (
        f"[{slots[0]}] LOG:  terminating walsender process due to replication timeout"
    )
    try:
        # Keep the log on the guest. An unavailable log cannot establish cause.
        probe = f'tail -c +{offset + 1} "$PGDATA.log" | grep -Fq "{marker}"'
        return source.run(f"if {probe}; then echo yes; fi", timeout=2) == "yes"
    except (OSError, subprocess.SubprocessError, Refused, UnicodeError):
        return False


def backup_failure(stderr, source=None, offset=None):
    # Expose only a bounded diagnosis. SSH arguments and arbitrary stderr
    # may include private paths or connection details.
    if isinstance(stderr, bytes):
        stderr = stderr.decode("utf-8", errors="replace")
    text = (stderr or "").lower()
    for reason in (
        "no space left on device",
        "permission denied",
        "timeout expired",
        "connection timed out",
        "connection refused",
        "no route to host",
        "authentication failed",
        "requested wal segment",
        "checksum verification failed",
        "input/output error",
    ):
        if reason in text:
            return reason
    if "terminating connection due to administrator command" in text:
        return "connection terminated by administrator"
    if any(
        reason in text
        for reason in (
            "could not receive data from wal stream",
            "could not send feedback packet",
            "unexpected termination of replication stream",
        )
    ):
        if sender_timed_out(source, text, offset):
            return "WAL sender replication timeout"
        return "WAL stream interrupted"
    if "could not read copy data" in text or "copy stream ended before" in text:
        return "COPY stream interrupted"
    for reason in (
        "could not read",
        "connection reset",
        "server closed the connection",
    ):
        if reason in text:
            return reason
    return "unclassified error"


class Node:
    def __init__(self, guest, name, data=DATA):
        if not re.fullmatch(DATA + r"(?:_[a-z0-9_]+)?", data):
            raise ValueError("invalid guest data path")
        self.data = data
        self.guest, self.name = guest, name
        self.id, self.ip = guest.id, str(IPv4Address(guest.ip))
        self.process = guest.proc

    def check_identity(self):
        if (
            self.guest.id != self.id
            or self.guest.ip != self.ip
            or self.guest.proc is not self.process
        ):
            raise Refused("guest binding changed")

    def command(self, command):
        self.check_identity()
        return (
            f"sudo -n -u postgres env -i PATH={BIN}:/usr/bin:/bin "
            f"PGDATA={self.data} PGHOST={self.data} PGPORT=5432 PGUSER=postgres PGDATABASE=postgres "
            "PGOPTIONS='-c synchronous_commit=local -c statement_timeout=5000' "
            f"sh -ceu {shlex.quote('umask 077; ' + command)}"
        )

    def run(self, command, data="", timeout=10):
        return self.guest.run(self.command(command), data=data, timeout=timeout)

    def query(self, sql):
        return self.run("psql -XAtqw -v ON_ERROR_STOP=1", sql + "\n")

    def wal_directory(self):
        # Only the original streaming replicas have a dedicated volume.
        # The archive and both recovery copies must be self-contained.
        if self.data == DATA and self.name in ("b", "c") and self.guest.wal_root:
            return self.guest.wal_root + "/log"
        return None

    def initialize_segments(self):
        # Avoid writing out an entire segment on each raw APFS allocation.
        return not self.guest.raw_disk or self.guest.reference

    def check_storage(self):
        path = self.run('readlink -e "$PGDATA/pg_wal"')
        if path != (self.wal_directory() or self.data + "/pg_wal"):
            raise RuntimeError("unexpected PostgreSQL log location")
        row = self.query("""SELECT current_setting('fsync'), current_setting('full_page_writes'),
            current_setting('wal_sync_method'), current_setting('wal_init_zero'),
            current_setting('wal_recycle'),
            (SELECT setting FROM pg_settings WHERE name='commit_delay'),
            current_setting('commit_siblings')""")
        sync, full, method, zero, recycle, delay, siblings = row.split("|")
        if int(delay) != self.guest.commit_delay_us or int(siblings) != (
            5 if self.guest.reference else 0
        ):
            raise RuntimeError("unexpected group commit settings")
        if sync != "on" or full != "on":
            raise RuntimeError("unsafe PostgreSQL storage settings")
        expected = "on" if self.initialize_segments() else "off"
        if zero != expected or recycle != expected:
            raise RuntimeError("unexpected PostgreSQL log allocation policy")
        return {
            "wal_directory": path,
            "fsync": sync,
            "full_page_writes": full,
            "wal_sync_method": method,
            "commit_delay_us": int(delay),
            "commit_siblings": int(siblings),
            "wal_init_zero": zero,
            "wal_recycle": recycle,
        }

    def start(self, *, source=None, password=None, downstream=None, restored=False):
        config = f"""
listen_addresses = '{self.ip}'
unix_socket_directories = '{self.data}'
port = 5432
shared_buffers = '24MB'
max_connections = 125
wal_level = replica
track_wal_io_timing = on
wal_buffers = '{self.guest.wal_buffers}'
# Share log flushes across the concurrent connections. Commit still
# returns only after replay. The clock includes this wait.
commit_delay = {self.guest.commit_delay_us}
commit_siblings = {5 if self.guest.reference else 0}
wal_keep_size = '128MB'
hot_standby = on
synchronous_standby_names = '{downstream.name if downstream else ""}'
wal_receiver_status_interval = '1s'
wal_init_zero = {"on" if self.initialize_segments() else "off"}
wal_recycle = {"on" if self.initialize_segments() else "off"}
wal_retrieve_retry_interval = '250ms'
wal_sender_timeout = '5s'
wal_receiver_timeout = '5s'
log_min_error_statement = panic
log_parameter_max_length_on_error = 0
"""
        hba = "local postgres postgres peer\n"
        if downstream:
            # Match Route: the client forwards to A. Each replacement
            # receives connections from its own local SSH server only.
            gateway = "10.91.0.14" if self.name == "a" else self.ip
            hba += (
                f"host postgres service {gateway}/32 scram-sha-256\n"
                f"host replication repl_{downstream.name} {downstream.ip}/32 scram-sha-256\n"
            )
        if self.name == "b" and self.data == DATA:
            hba += "host replication repl_vault 10.91.0.14/32 scram-sha-256\n"
        if restored:
            if source or self.data == DATA:
                raise ValueError("restore requires a fresh path without an upstream")
            config += "primary_conninfo = ''\nprimary_slot_name = ''\n"
        elif source:
            directory = self.wal_directory()
            wal = f"--waldir={shlex.quote(directory)} " if directory else ""
            role = f"repl_{self.name}"
            self.run(
                'set -C; cat > "$PGDATA.pass"',
                f"{source.ip}:5432:replication:{role}:{password}\n",
            )
            offset = backup_log_offset(source)
            try:
                self.run(
                    'unset PGOPTIONS; PGPASSFILE="$PGDATA.pass" PGCONNECT_TIMEOUT=4 '
                    f'pg_basebackup {wal}-h {source.ip} -U {role} -w -D "$PGDATA" {BACKUP_WAL} -c fast; '
                    'touch "$PGDATA/standby.signal"',
                    timeout=300,
                )
            except subprocess.TimeoutExpired:
                raise RuntimeError(f"replica {self.name} seed timed out") from None
            except subprocess.CalledProcessError as error:
                cause = backup_failure(error.stderr, source, offset)
                raise RuntimeError(
                    f"replica {self.name} seed failed ({cause})"
                ) from None
            config += (
                f"primary_conninfo = 'host={source.ip} port=5432 user={role} "
                f"application_name={self.name} passfile={self.data}.pass connect_timeout=2'\n"
            )
        else:
            self.run(
                'initdb -D "$PGDATA" --auth-local=peer --auth-host=reject '
                "--no-locale -E UTF8 --data-checksums "
                + ("--wal-segsize=16" if self.guest.reference else "--wal-segsize=64"),
                timeout=60,
            )
        self.run('cat > "$PGDATA/pg_hba.conf"', hba)
        self.run('cat >> "$PGDATA/postgresql.conf"', config)
        options = ""
        if restored:
            options = (
                "-o '-c listen_addresses= -c recovery_target=immediate -c recovery_target_action=promote "
                "-c restore_command=/bin/false'"
            )
        self.run(f'pg_ctl -l "$PGDATA.log" -w -t 30 {options} start', timeout=35)

    def synchronous(self, standby):
        return (
            self.query(f"""
            SELECT current_setting('synchronous_standby_names') = '{standby.name}'
            AND current_setting('fsync') = 'on'
            AND current_setting('full_page_writes') = 'on'
            AND count(*) = 1 AND bool_and(
                state = 'streaming' AND sync_state = 'sync'
                AND application_name = '{standby.name}' AND usename = 'repl_{standby.name}'
                AND client_addr = '{standby.ip}' AND replay_lsn IS NOT NULL
            ) FROM pg_stat_replication;
        """)
            == "t"
        )


class Hosts:
    def __init__(self, a, b, c):
        self.a, self.b, self.c = Node(a, "a"), Node(b, "b"), Node(c, "c")
        if len({a.id, b.id, c.id}) != 3 or len({a.ip, b.ip, c.ip}) != 3:
            raise Refused("duplicate guest binding")
        self._directory = a.path.parent.resolve(strict=True)
        if any(g.path.parent.resolve(strict=True) != self._directory for g in (b, c)):
            raise Refused("guests must share a controller directory")
        self.password = secrets.token_hex(24)
        self.vault_password = secrets.token_hex(24)
        self._armed = None
        self._fence_requested = False
        self._promotion_lsn = None
        self.promoted_timeline = None

    def setup(self):
        b_pass, c_pass = secrets.token_hex(24), secrets.token_hex(24)
        self.a.start(downstream=self.b)
        self.a.query(SCHEMA_FILE.read_text())
        self.a.query(f"""
            INSERT INTO {SCHEMA}.policy(max_entries) VALUES ({LIMIT});
            CREATE ROLE service LOGIN CONNECTION LIMIT 96
                PASSWORD '{self.password}' IN ROLE {SCHEMA}_api;
            CREATE ROLE repl_b REPLICATION LOGIN PASSWORD '{b_pass}';
            CREATE ROLE repl_c REPLICATION LOGIN PASSWORD '{c_pass}';
            CREATE ROLE repl_vault REPLICATION LOGIN PASSWORD '{self.vault_password}';
        """)
        self.b.start(source=self.a, password=b_pass, downstream=self.c)
        wait_for(lambda: self.a.synchronous(self.b), "B did not synchronize with A")
        self.c.start(source=self.b, password=c_pass)
        wait_for(lambda: self.replica(self.c.id).streaming, "C did not connect to B")
        check_access(
            SCHEMA,
            LIMIT,
            lambda sql: self.a.query("SET SESSION AUTHORIZATION service; " + sql),
        )

    def writer_healthy(self):
        # A rejecting connections is still reachable. Only pg_isready's
        # explicit no-response status qualifies as a lost probe.
        code = self.c.run(
            f"rc=0; pg_isready -q -h {self.a.ip} -U service -t 1 || rc=$?; echo $rc",
            timeout=6,
        )
        if code not in ("0", "1", "2"):
            raise Refused("writer probe failed")
        return code != "2"

    def replica(self, vm_id):
        node, upstream = {
            self.b.id: (self.b, self.a),
            self.c.id: (self.c, self.b),
        }[vm_id]
        # A disconnected B has no receiver timeline. Only the original,
        # freshly seeded chain can be armed. A stale restartpoint that
        # disagrees with that timeline must fail the controller's check.
        row = node.query("""
            SELECT system_identifier, coalesce(nullif(received_tli, 0), timeline_id),
                   pg_is_in_recovery(), pg_last_wal_replay_lsn(),
                   pg_get_wal_replay_pause_state(), status, sender_host, sender_port
            FROM pg_control_system() CROSS JOIN pg_control_checkpoint()
            LEFT JOIN pg_stat_wal_receiver ON true;
        """)
        system, timeline, recovery, replay, pause, status, host, port = row.split("|")
        if pause != "not paused" or recovery != "t":
            raise Refused("standby cannot replay WAL")
        changing = status in ("starting", "stopping", "waiting", "restarting")
        if (host and host != upstream.ip) or (port and port != "5432"):
            raise Refused("unexpected WAL sender")
        if not changing and (status, host, port) not in (
            ("", "", ""),
            ("streaming", upstream.ip, "5432"),
        ):
            raise Refused("unexpected WAL receiver")
        return Replica(
            node.id,
            system,
            int(timeline),
            True,
            replay,
            upstream.id if host else None,
            status == "streaming",
            changing,
        )

    def plan(self):
        if self._fence_requested or not self.a.synchronous(self.b):
            raise Refused("expected one fresh synchronous writer")
        row = self.a.query("""
            SELECT system_identifier, pg_walfile_name(pg_current_wal_lsn()),
                   pg_create_restore_point('before_partition')
            FROM pg_control_system();
        """)
        system, wal_file, lsn = row.split("|")
        plan = Plan(self.a.id, self.b.id, self.c.id, system, int(wal_file[:8], 16), lsn)

        def caught_up():
            for node in (self.b, self.c):
                replica = self.replica(node.id)
                if replica.system_id != system or replica.timeline != plan.timeline:
                    raise Refused("standby on a different database or timeline")
                if not replica.streaming or _position(replica.replay_lsn) < _position(
                    lsn
                ):
                    return False
            return True

        wait_for(caught_up, "standbys missed the acknowledged WAL barrier")
        self._armed = plan
        return plan

    def authorize(self, plan, directory):
        self.a.guest.fabric.counters()
        for node in (self.a, self.b, self.c):
            node.check_identity()
        return (
            not self._fence_requested
            and self._armed == plan
            and directory.resolve(strict=True) == self._directory
        )

    def fence(self, vm_id):
        self.a.check_identity()
        if not self._armed or vm_id != self.a.id or self._fence_requested:
            raise Refused("unarmed fence target")
        self._fence_requested = True
        if self.a.guest.kill() is not None:
            raise Refused("ambiguous guest shutdown")

    def off(self, vm_id):
        self.a.check_identity()
        return vm_id == self.a.id and self.a.guest.off()

    def promote(self, vm_id):
        self.a.guest.fabric.counters()
        if (
            vm_id != self.b.id
            or not self._fence_requested
            or self.off(self.a.id) is not True
        ):
            raise Refused("promotion requires a fenced writer")
        self.b.run("pg_ctl -w -t 20 promote", timeout=25)
        self._promotion_lsn = self.b.query(
            "SELECT pg_create_restore_point('after_promotion')"
        )

    def ready(self, plan):
        if plan != self._armed or not self._promotion_lsn:
            raise Refused("no promotion for this plan")
        row = self.b.query("""
            SELECT system_identifier, pg_walfile_name(pg_current_wal_lsn()),
                   current_setting('transaction_read_only') FROM pg_control_system();
        """)
        system, wal_file, readonly = row.split("|")
        timeline = int(wal_file[:8], 16)
        if (
            system != plan.system_id
            or timeline != plan.timeline + 1
            or readonly != "off"
        ):
            raise Refused("unexpected writer after promotion")
        if not self.b.synchronous(self.c):
            return False
        c = self.replica(self.c.id)
        if c.system_id != system or c.timeline not in (plan.timeline, timeline):
            raise Refused("unexpected standby after promotion")
        if not c.streaming or c.timeline != timeline:
            return False
        if _position(c.replay_lsn) < _position(self._promotion_lsn):
            return False
        self.promoted_timeline = timeline
        return True
