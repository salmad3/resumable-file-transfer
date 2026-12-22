"""Recover the promoted guest's shard through a fourth guest and a new timeline."""

import secrets
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor

import population
from fence import Refused
from hosts import BACKUP_WAL, DATA, Node, backup_failure, backup_log_offset
from lab import wait_for
from restore import Receipt, check_primary, check_refusal, identity, streaming
from restore_checks import Checks, UnconfirmedWrite

RESTORED = DATA + "_restored"


def digest(node):
    return node.run('sha256sum "$PGDATA/backup_manifest"').split()[0]


def verify(node, receipt):
    if digest(node) != receipt.manifest_sha256:
        raise ValueError("unexpected backup manifest")
    control = node.run('LC_ALL=C pg_controldata "$PGDATA"')
    fields = dict(line.split(":", 1) for line in control.splitlines() if ":" in line)
    if fields.get("Database system identifier", "").strip() != receipt.system_id:
        raise ValueError("backup from a different cluster")
    node.run('pg_verifybackup -q "$PGDATA"', timeout=300)


class BackupError(RuntimeError):
    """A backup failure that contains only safe diagnostic labels."""


def base_backup(store, writer, max_rate, offset=None):
    # Classify failures in the worker so every call to result() is safe to log.
    try:
        store.run(
            'unset PGOPTIONS; PGPASSFILE="$PGDATA.pass" PGCONNECT_TIMEOUT=4 '
            f'pg_basebackup -w -h {writer.ip} -U repl_vault -D "$PGDATA" '
            f"-c fast {BACKUP_WAL} --max-rate={max_rate}M --manifest-checksums=SHA256",
            timeout=300,
        )
    except subprocess.TimeoutExpired:
        raise BackupError("guest backup timed out") from None
    except subprocess.CalledProcessError as error:
        cause = backup_failure(error.stderr, writer, offset)
        raise BackupError(
            f"guest backup failed (exit {error.returncode}, {cause})"
        ) from None
    except Refused:
        raise BackupError("guest backup identity check failed") from None
    except OSError:
        raise BackupError("guest backup transport error") from None
    except UnicodeError:
        raise BackupError("guest backup text conversion failed") from None


def capture(writer, store, password, app, checks):
    system_id, timeline = identity(writer)
    db_bytes = int(writer.query("SELECT pg_database_size(current_database())"))
    max_rate = 64 if db_bytes > 256 * 1024**2 else 8
    store.run(
        'set -C; cat > "$PGDATA.pass"',
        f"{writer.ip}:5432:replication:repl_vault:{password}\n",
    )
    offset = backup_log_offset(writer)
    with ThreadPoolExecutor(1) as worker:
        backup = worker.submit(base_backup, store, writer, max_rate, offset)

        def copying():
            if backup.done():
                raise RuntimeError("backup ended before the concurrent write")
            return streaming(writer)

        stage = "backup startup"
        try:
            wait_for(copying, "guest backup did not start")
            stage = "concurrent write"
            checks.during(app)
            stage = "overlap check"
            if backup.done():
                raise RuntimeError("backup completed before the overlap check")
            if not streaming(writer):
                raise RuntimeError("backup no longer streaming at the overlap check")
        except Exception as error:
            # Shutdown alone would discard a simultaneous worker failure.
            # Keep both stages visible without exposing the request or SSH output.
            try:
                backup.result()
            except BackupError as failure:
                detail = f"{stage} failed"
                if isinstance(error, UnconfirmedWrite):
                    detail = str(error)
                raise BackupError(f"{detail} and {failure}") from None
            raise
        backup.result()
    receipt = Receipt(system_id, digest(store), timeline)
    verify(store, receipt)
    return receipt, max_rate, db_bytes


def copy_backup(store, dest):
    # The input is our own disposable cluster. Relay its bytes between
    # pinned SSH sessions without leaving a third copy on the controller.
    store.check_identity()
    dest.run('mkdir -m 700 "$PGDATA"')
    send = [*store.guest.ssh(), f"sudo -n -u postgres tar -C {store.data} -cf - ."]
    receive = [*dest.guest.ssh(), f"sudo -n -u postgres tar -C {dest.data} -xf -"]
    with subprocess.Popen(
        send, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE
    ) as writer:
        try:
            subprocess.run(receive, stdin=writer.stdout, check=True, timeout=300)
            if writer.wait(timeout=10):
                raise RuntimeError("backup transfer failed")
        finally:
            if writer.poll() is None:
                writer.kill()


def stop(node):
    node.run(
        'pg_ctl -m fast -w -t 30 stop; test ! -e "$PGDATA/postmaster.pid"', timeout=35
    )


def run(hosts, app, route, vault, workload, roster):
    if not __debug__:
        raise RuntimeError("assertions required")
    store = Node(vault, "vault", DATA + "_archive")
    if store.id in {hosts.a.id, hosts.b.id, hosts.c.id} or store.ip != "10.91.0.14":
        raise ValueError("expected an independent backup guest")
    if not hosts.off(hosts.a.id) or not hosts.b.synchronous(hosts.c):
        raise RuntimeError("expected fenced A and a healthy B to C chain")
    checks = Checks()
    checks.seed(app)
    start = time.monotonic()
    receipt, max_rate, db_bytes = capture(
        hosts.b, store, hosts.vault_password, app, checks
    )
    backup_ms = round(1000 * (time.monotonic() - start))
    checks.after(app)

    route.close()
    wait_for(lambda: app.routed([]), "routes still open before restore")
    stop(hosts.b)
    stop(hosts.c)
    start = time.monotonic()
    # Both old directories stay offline. Never attach a standby that
    # replayed transactions beyond the backup's recovery point.
    primary = Node(hosts.c.guest, "c", RESTORED)
    peer = Node(hosts.b.guest, "b", RESTORED)
    copy_backup(store, primary)
    verify(primary, receipt)
    primary.run(
        'cd "$PGDATA"; test ! -e standby.signal; : > postgresql.auto.conf; touch recovery.signal'
    )
    primary.start(restored=True, downstream=peer)
    # Inspect the recovered data with only the local administrative socket.
    # Do not expose a service port until quarantine and key rotation finish.
    timeline = check_primary(primary, receipt, "", peer.name)
    probe = vault.run(f"rc=0; pg_isready -q -h {primary.ip} -t 2 || rc=$?; echo $rc")
    if probe != "2":
        raise RuntimeError("restored guest reachable before quarantine")
    inventory = population.inventory(primary, workload, roster)
    checks.quarantine(primary)
    password = secrets.token_hex(24)
    primary.query(f"ALTER ROLE repl_b PASSWORD '{password}'")
    stop(primary)
    primary.run('pg_ctl -l "$PGDATA.log" -w -t 30 start', timeout=35)
    assert check_primary(primary, receipt, primary.ip, peer.name) == timeline
    route(primary.guest)
    refused = check_refusal(app, checks)
    peer.start(source=primary, password=password)
    wait_for(lambda: primary.synchronous(peer), "new standby did not synchronize", 40)
    assert peer.query("SELECT pg_is_in_recovery()") == "t"
    assert (
        peer.query("SELECT system_identifier FROM pg_control_system()")
        == receipt.system_id
    )
    wait_for(app.all_routed, "recovered shard unavailable", 40)
    checks.recovered(app)
    checks.on_standby(peer)
    assert hosts.off(hosts.a.id) and primary.synchronous(peer)
    restore_ms = round(1000 * (time.monotonic() - start))
    verify(store, receipt)
    return {
        "recovered_before_quarantine": inventory,
        "offline_quarantine": True,
        "source": hosts.b.name,
        "archive": vault.name,
        "writer": primary.name,
        "standby": peer.name,
        "source_timeline": receipt.timeline,
        "restored_timeline": timeline,
        "database_bytes_before_backup": db_bytes,
        "copy_limit_mib_s": max_rate,
        "backup_and_verify_ms": backup_ms,
        "restore_and_check_ms": restore_ms,
        "refused_without_standby": refused,
        "verified": checks.verified,
    }
