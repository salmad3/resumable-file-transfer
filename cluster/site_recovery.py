"""Recover a named point beyond a base backup after removing the source site."""

import hashlib
import json
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from lab import PORT, Lab, database, wait_for
from restore import Receipt, check_primary, check_refusal, fingerprint, identity, verify
from scenario import SCHEMA
from site_receipts import SiteChecks
from stack import LANGUAGES, LIMIT, running


def elapsed(start):
    return round(1000 * (time.monotonic() - start), 2)


@contextmanager
def shipping(writer, wal):
    wal.mkdir(mode=0o700)
    # A receiver can flush but cannot apply. Only b may fulfill remote_apply.
    with subprocess.Popen(
        ["pg_receivewal", "-D", wal, "--synchronous", "--no-loop", "--no-password"],
        env=dict(writer.env, PGAPPNAME="archive"),
    ) as receiver:

        def streaming():
            if receiver.poll() is not None:
                raise RuntimeError("archive receiver exited early")
            return (
                writer.query(
                    "SELECT count(*) FROM pg_stat_replication "
                    "WHERE application_name='archive' AND state='streaming' AND sync_state='async'"
                )
                == "1"
            )

        try:
            wait_for(streaming, "archive did not start streaming")
            yield
            if not streaming():
                raise RuntimeError("lost archive stream")
            receiver.kill()
            if receiver.wait(timeout=10) != -signal.SIGKILL:
                raise RuntimeError("expected abrupt receiver loss")
        finally:
            if receiver.poll() is None:
                receiver.kill()


@dataclass(frozen=True)
class Target:
    receipt: Receipt
    name: str
    lsn: str
    gap: str
    last: str
    partial: str
    hashes: dict[str, str]
    marked: float


def inventory(wal):
    # Only finalized segments are eligible for recovery.
    return {
        file.name: hashlib.sha256(file.read_bytes()).hexdigest()
        for file in sorted(wal.iterdir())
        if re.fullmatch("[0-9A-F]{24}", file.name)
    }


class ClientJournal:
    """Keep the client's receipts and their digest outside the failed site."""

    def __init__(self, path):
        self.path = path
        self.digest = hashlib.sha256()
        self.created = False

    def append(self, point, phase, receipt):
        row = json.dumps([point, phase, receipt], sort_keys=True).encode() + b"\n"
        with self.path.open("r+b" if self.created else "xb") as out:
            out.seek(0, os.SEEK_END)
            out.write(row)
            out.flush()
            os.fsync(out.fileno())
        if not self.created:
            directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            self.created = True
        self.digest.update(row)

    def read(self, point):
        data = self.path.read_bytes()
        if hashlib.sha256(data).digest() != self.digest.digest():
            raise ValueError("client journal changed")
        rows = [json.loads(line) for line in data.splitlines()]
        if [entry[:2] for entry in rows] != [
            [point, "partial"],
            [point, "disconnected"],
        ]:
            raise ValueError("missing or unrelated receipts")
        return [entry[2] for entry in rows]


def await_partial(writer, wal):
    lsn = writer.query("SELECT pg_current_wal_flush_lsn()")
    name = writer.query(f"SELECT pg_walfile_name('{lsn}')")
    wait_for(
        lambda: (
            writer.query(
                "SELECT count(*) FROM pg_stat_replication WHERE application_name='archive' "
                f"AND flush_lsn >= '{lsn}'"
            )
            == "1"
            and (wal / (name + ".partial")).is_file()
        ),
        "receiver never flushed the unsealed segment",
    )
    return name


def archive(app, base, wal, checks, journal):
    writer = app.lab.a
    cluster, timeline = identity(writer)
    if timeline != 1:
        raise ValueError("this rehearsal requires a fresh source timeline")
    checks.seed(app)
    with shipping(writer, wal):
        writer.run(
            "pg_basebackup",
            "-D",
            base,
            "-X",
            "stream",
            "-c",
            "fast",
            "--manifest-checksums=SHA256",
        )
        receipt = Receipt(cluster, fingerprint(base), timeline)
        verify(base, receipt)
        # The ordinary restore drill performs this operation during backup.
        # Here it must be recovered entirely from the separate WAL stream.
        checks.during(app)
        checks.inventory(writer, late=False)
        name = "site_" + secrets.token_hex(12)
        # A known record payload lets the damage test flip data rather
        # than guessing whether a byte belongs to padding or a page header.
        writer.query(f"SELECT pg_logical_emit_message(true,'lab','{name}')")
        gap = writer.query("SELECT pg_walfile_name(pg_switch_wal())")
        lsn = writer.query(f"SELECT pg_create_restore_point('{name}')")
        marked = time.monotonic()
        last = writer.query("SELECT pg_walfile_name(pg_switch_wal())")
        wait_for(lambda: (wal / last).is_file(), "target segment was not archived")
        journal.append(name, "partial", checks.before_loss(app))
        partial = await_partial(writer, wal)
    disconnected = time.monotonic()
    journal.append(name, "disconnected", checks.after_loss(app))
    if (
        partial <= last
        or (wal / partial).exists()
        or not (wal / (partial + ".partial")).is_file()
    ):
        raise RuntimeError("expected the latest segment to remain incomplete")
    hashes = inventory(wal)
    if (
        gap not in hashes
        or last not in hashes
        or gap >= last
        or (base / "pg_wal" / gap).exists()
    ):
        raise RuntimeError("expected a separate post-backup segment before the target")
    return Target(receipt, name, lsn, gap, last, partial, hashes, marked), disconnected


def stop_source(lab):
    # Require successful, blocking stops of the processes this lab created.
    # Network silence alone never grants authority to promote a replacement.
    for node in (lab.a, lab.b, lab.c):
        node.ctl("stop", "-m", "immediate")
        if (node.data / "postmaster.pid").exists() or (
            node.path / (".s.PGSQL." + PORT)
        ).exists():
            raise RuntimeError("source still active")


def require_removed(source):
    try:
        source.lstat()
    except FileNotFoundError:
        return
    raise RuntimeError("source site still present")


def load_copy(node, base, target, wal, *, gap_test=False):
    shutil.copytree(base, node.data)
    verify(node.data, target.receipt)
    # Keep the target across an unclean restart. Refuse any unreviewed
    # source overrides and remove these settings before seeding a standby.
    overrides = node.data / "postgresql.auto.conf"
    if any(
        line.strip() and not line.lstrip().startswith("#")
        for line in overrides.read_text().splitlines()
    ):
        raise ValueError("unexpected source overrides")
    overrides.write_text(f"""
restore_command = 'cp {wal}/%f %p'
recovery_target_name = '{target.name}'
recovery_target_timeline = '{target.receipt.timeline}'
recovery_target_action = '{"shutdown" if gap_test else "pause"}'
hot_standby = {"off" if gap_test else "on"}
""")
    (node.data / "recovery.signal").touch(exist_ok=False)
    with (node.data / "postgresql.conf").open("a") as conf:
        conf.write(f"""
listen_addresses = ''
unix_socket_directories = '{node.path}'
synchronous_standby_names = 'b'
""")
    node.ctl("start")


def payload_offset(data, marker):
    # The payload can cross a WAL page header. At least one half stays
    # contiguous because our marker is shorter than a single page.
    parts = (marker[: len(marker) // 2], marker[len(marker) // 2 :])
    for part in parts:
        offset = data.find(part)
        if offset >= 0:
            return offset
    raise ValueError("WAL test payload missing")


def reject_damage(root, base, target, wal, *, fault):
    # Bypass the normal digest check to exercise PostgreSQL itself. Never
    # change a hard link to the good archive.
    with tempfile.TemporaryDirectory(dir=root) as scratch:
        node = Lab(Path(scratch)).a
        broken = Path(scratch) / "damaged"
        broken.mkdir()
        for name in target.hashes:
            if name != target.gap:
                (broken / name).hardlink_to(wal / name)
        if fault != "missing":
            path = shutil.copyfile(wal / target.gap, broken / target.gap)
            offset = 0
            if fault == "record":
                offset = payload_offset(path.read_bytes(), target.name.encode())
            with path.open("r+b") as segment:
                segment.seek(offset)
                original = segment.read(1)
                segment.seek(offset)
                segment.write(bytes([original[0] ^ 1]))
        try:
            print(
                f"Expecting PostgreSQL to reject damaged WAL ({fault}).",
                file=sys.stderr,
            )
            try:
                load_copy(node, base, target, broken, gap_test=True)
            except subprocess.CalledProcessError as error:
                if error.cmd[0] != "pg_ctl":
                    raise
            # With hot_standby off, pg_ctl may report success as soon as
            # replay starts. Require a stopped server and the exact failure.
            wait_for(
                lambda: not (node.data / "postmaster.pid").exists(),
                "damaged archive left a live recovery process",
                5,
            )
            log = node.log.read_text()
            if (
                "recovery ended before configured recovery target was reached"
                not in log
            ):
                raise AssertionError(f"unexpected {fault} WAL outcome: {log[-1200:]}")
        finally:
            node.close()


def verify_pause(writer, target, checks):
    wait_for(
        lambda: writer.query("SELECT pg_get_wal_replay_pause_state()") == "paused",
        "recovery did not pause at the target",
    )
    if writer.query("SELECT pg_last_wal_replay_lsn()") != target.lsn:
        raise RuntimeError("replay stopped at a different log position")
    checks.inventory(writer, late=False)


def recover(lab, source, base, target, wal, checks, journal, cut):
    require_removed(source)
    if inventory(wal) != target.hashes:
        raise ValueError("archive inventory changed")
    writer = lab.a
    load_copy(writer, base, target, wal)
    verify_pause(writer, target, checks)
    paused_ms = elapsed(cut)
    require_removed(source)
    interrupted = time.monotonic()
    writer.close()
    writer.ctl("start")
    verify_pause(writer, target, checks)
    restart_ms = elapsed(interrupted)
    receipts = journal.read(target.name)
    checks.validate(receipts)
    require_removed(source)
    writer.query("SELECT pg_wal_replay_resume()")
    timeline = check_primary(writer, target.receipt, "", "b")
    # The source had no ALTER SYSTEM overrides. Reset the lab-only
    # settings through PostgreSQL and restart to clear startup parameters.
    writer.query("ALTER SYSTEM RESET ALL")
    writer.ctl("restart", "-m", "fast")
    assert writer.query("SHOW restore_command") == ""
    assert writer.query("SHOW recovery_target_name") == ""
    assert check_primary(writer, target.receipt, "", "b") == timeline
    checks.quarantine(writer, receipts)
    lab.route(writer)
    with running(lab) as app:
        refusal_start = time.monotonic()
        refused = check_refusal(app, checks)
        refusal_ms = elapsed(refusal_start)
        lab.b.start(writer)
        wait_for(writer.synchronous, "recovery site lacks a synchronous standby")
        assert lab.b.query("SELECT pg_is_in_recovery()") == "t"
        assert (
            lab.b.query("SELECT system_identifier FROM pg_control_system()")
            == target.receipt.system_id
        )
        app.start_routing()
        read_at = checks.round_trip(app)
        ready_ms = round(1000 * (read_at - cut), 2)
        checks.recovered(app)
        checks.on_standby(lab.b)
    return {
        "source_timeline": target.receipt.timeline,
        "restored_timeline": timeline,
        "target_lsn": target.lsn,
        "target_segment": target.last,
        "restarted_at_target": True,
        "excluded_partial": target.partial + ".partial",
        "acknowledged_in_partial": receipts[0]["operation"],
        "acknowledged_after_disconnect": receipts[1]["operation"],
        "cut_to_verified_replay_ms": paused_ms,
        "cut_to_proxy_write_read_ms": ready_ms,
        "forced_restart_and_recheck_ms": restart_ms,
        "refusal_checks_ms": refusal_ms,
        "refused_without_standby": refused,
    }


def drill(root):
    base, wal = root / "backup", root / "wal"
    checks = SiteChecks()
    journal = ClientJournal(root / "client.jsonl")
    with database(SCHEMA, LIMIT) as site:
        source = site.base
        version = int(site.a.query("SHOW server_version_num"))
        with running(site) as app:
            target, disconnected = archive(app, base, wal, checks, journal)
            checks.inventory(site.a, late=True)
            cut = time.monotonic()
        stop_source(site)
    lab = Lab(root)
    try:
        report = recover(lab, source, base, target, wal, checks, journal, cut)
    finally:
        lab.b.close()
        lab.a.close()
    for fault in ("missing", "header", "record"):
        reject_damage(root, base, target, wal, fault=fault)
    return {
        "service": SCHEMA,
        "postgres_version_num": version,
        "adapters": LANGUAGES,
        "rejected_gap": target.gap,
        "archived_segments": len(target.hashes),
        "marker_to_cut_ms": round(1000 * (cut - target.marked), 2),
        "archive_disconnect_to_cut_ms": round(1000 * (cut - disconnected), 2),
        "rejected_corruption": ["header", "record"],
        "verified": checks.verified,
        **report,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("run the drill with assertions enabled")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
        print(json.dumps(drill(Path(tmp)), sort_keys=True))
