"""Restore an online base backup into an isolated, disposable shard."""

import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

from lab import ENV, STREAM_WAL, Lab, database, wait_for
from restore_checks import Checks, UnconfirmedWrite
from scenario import SCHEMA
from stack import LANGUAGES, LIMIT, running


@dataclass(frozen=True)
class Receipt:
    system_id: str
    manifest_sha256: str
    timeline: int


def fingerprint(path):
    return hashlib.sha256((path / "backup_manifest").read_bytes()).hexdigest()


def identity(writer):
    row = writer.query(
        "SELECT system_identifier, pg_walfile_name(pg_current_wal_lsn()) FROM pg_control_system()"
    )
    system_id, wal = row.split("|")
    return system_id, int(wal[:8], 16)


def streaming(writer):
    return (
        writer.query(
            "SELECT count(*) FROM pg_stat_progress_basebackup "
            "WHERE phase = 'streaming database files'"
        )
        == "1"
    )


def online_backup(app, target, checks):
    writer = app.lab.a
    system_id, timeline = identity(writer)
    # Cap copying so we can observe a committed operation inside the backup.
    with subprocess.Popen(
        [
            "pg_basebackup",
            "-D",
            target,
            *STREAM_WAL,
            "-c",
            "fast",
            "--max-rate=8M",
            "--manifest-checksums=SHA256",
        ],
        env=writer.env,
        start_new_session=True,
    ) as backup:

        def copying():
            if backup.poll() is not None:
                raise RuntimeError("backup ended before the concurrent write")
            return streaming(writer)

        try:
            wait_for(copying, "backup did not start streaming")
            checks.during(app)
            if not copying():
                raise RuntimeError("backup finished before the write was acknowledged")
            if backup.wait(timeout=90):
                raise RuntimeError("pg_basebackup failed")
        except UnconfirmedWrite as error:
            status = backup.poll()
            state = "running at cleanup" if status is None else f"exited {status}"
            raise AssertionError(f"{error}, pg_basebackup {state}") from None
        finally:
            if backup.poll() is None:
                # Stop the WAL receiver too, before the lab tears down its writer.
                try:
                    os.killpg(backup.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
    return Receipt(system_id, fingerprint(target), timeline)


def verify(path, receipt):
    if fingerprint(path) != receipt.manifest_sha256:
        raise ValueError("unexpected manifest")
    # PostgreSQL 16 manifests do not include the cluster identifier.
    control = subprocess.check_output(
        ["pg_controldata", "-D", path],
        text=True,
        timeout=10,
        env=dict(ENV, LC_ALL="C"),
    )
    fields = dict(line.split(":", 1) for line in control.splitlines() if ":" in line)
    if fields.get("Database system identifier", "").strip() != receipt.system_id:
        raise ValueError("wrong source cluster")
    result = subprocess.run(
        ["pg_verifybackup", "--quiet", path],
        check=False,
        env=dict(ENV, LC_ALL="C"),
        timeout=60,
        text=True,
        stderr=subprocess.PIPE,
    )
    if result.returncode == 1:
        raise ValueError(result.stderr.strip())
    result.check_returncode()


@contextmanager
def altered_byte(path):
    # Preserve file length and change only the first byte.
    with path.open("r+b") as data:
        first = data.read(1)
        data.seek(0)
        data.write(bytes([first[0] ^ 1]))
        data.flush()
        try:
            yield
        finally:
            data.seek(0)
            data.write(first)


def negative_controls(base, archive, receipt, relation):
    # Damage a throwaway copy only. The restoration uses a separate copy
    # from the original archive after the source cluster has been removed.
    with tempfile.TemporaryDirectory(dir=base) as tmp:
        copy = shutil.copytree(archive, Path(tmp) / "damaged")

        def rejected(expected, reason):
            try:
                verify(copy, expected)
            except ValueError as exc:
                if reason in str(exc):
                    return
                raise
            raise AssertionError(f"accepted backup despite {reason}")

        rejected(replace(receipt, system_id="0"), "wrong source cluster")
        rejected(replace(receipt, manifest_sha256="0" * 64), "unexpected manifest")
        # Corrupt one byte in a real service table, preserving its length.
        if not re.fullmatch("base/[0-9]+/[0-9]+", relation):
            raise ValueError("expected a table in the default tablespace")
        with altered_byte(copy / relation):
            rejected(receipt, "checksum")
        # Corrupt the page header of the first bundled WAL segment.
        first_wal = min(
            path
            for path in (copy / "pg_wal").iterdir()
            if re.fullmatch("[0-9A-F]{24}", path.name)
        )
        with altered_byte(first_wal):
            rejected(receipt, "pg_waldump")
        (copy / "pg_wal").rename(Path(tmp) / "removed_wal")
        (copy / "pg_wal").mkdir()
        rejected(receipt, "pg_waldump")


def check_primary(primary, receipt, address, peer):
    wait_for(
        lambda: primary.query("SELECT pg_is_in_recovery()") == "f",
        "recovery did not finish",
    )
    system_id, timeline = identity(primary)
    if system_id != receipt.system_id or timeline <= receipt.timeline:
        raise RuntimeError("wrong system or recovery did not start a fresh timeline")
    if primary.query(f"SELECT max_entries FROM {SCHEMA}.policy") != str(LIMIT):
        raise RuntimeError("restored shard policy mismatch")
    if (
        primary.query("SHOW listen_addresses") != address
        or primary.query("SHOW synchronous_standby_names") != peer
    ):
        raise RuntimeError("unexpected writer settings after recovery")
    return timeline


def check_refusal(app, checks):
    refused = []
    for lang in LANGUAGES:
        for command in (checks.read, checks.write):
            if app.request(lang, command) != b"ERR IO\n":
                raise AssertionError(f"{lang} served traffic before a standby joined")
        refused.append(lang)
    return refused


def restore(lab, archive, receipt, checks):
    primary = lab.a
    shutil.copytree(archive, primary.data)
    verify(primary.data, receipt)
    # The original writer's ALTER SYSTEM settings override postgresql.conf.
    # Discard them on the verified, disposable copy before startup.
    (primary.data / "postgresql.auto.conf").write_text("")
    (primary.data / "recovery.signal").touch(exist_ok=False)
    with (primary.data / "postgresql.conf").open("a") as conf:
        conf.write(f"""
listen_addresses = ''
unix_socket_directories = '{primary.path}'
synchronous_standby_names = 'b'
""")
    primary.ctl(
        "start",
        "-o",
        "-c recovery_target=immediate -c recovery_target_action=promote -c restore_command=false",
    )
    timeline = check_primary(primary, receipt, "", "b")
    checks.quarantine(primary)
    lab.route(primary)
    with running(lab) as app:
        refused = check_refusal(app, checks)
        lab.b.start(primary)
        wait_for(primary.synchronous, "restored writer has no synchronous peer")
        assert lab.b.query("SELECT pg_is_in_recovery()") == "t"
        assert (
            lab.b.query("SELECT system_identifier FROM pg_control_system()")
            == receipt.system_id
        )
        checks.recovered(app)
        checks.on_standby(lab.b)
    return timeline, refused


def main():
    if not __debug__:
        raise RuntimeError("run the drill with assertions enabled")
    os.umask(0o077)
    checks = Checks()
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
        base = Path(tmp)
        archive = base / "archive"
        with database(SCHEMA, LIMIT) as source, running(source) as app:
            version = source.a.query("SHOW server_version_num")
            checks.seed(app)
            # Deliberately leave an obsolete peer in the archived settings.
            source.a.query("ALTER SYSTEM SET synchronous_standby_names = 'stale'")
            relation = source.a.query(f"SELECT pg_relation_filepath('{checks.table}')")
            started = time.monotonic()
            receipt = online_backup(app, archive, checks)
            backup_ms = round(1000 * (time.monotonic() - started))
            checks.after(app)
        verify(archive, receipt)
        negative_controls(base, archive, receipt, relation)
        target = Lab(base)
        try:
            started = time.monotonic()
            timeline, refused = restore(target, archive, receipt, checks)
            restore_ms = round(1000 * (time.monotonic() - started))
        finally:
            target.b.close()
            target.a.close()
        verify(archive, receipt)
        print(
            json.dumps(
                {
                    "service": SCHEMA,
                    "postgres_version_num": int(version),
                    "backup_ms": backup_ms,
                    "restore_and_check_ms": restore_ms,
                    "rejected": [
                        "wrong_cluster",
                        "wrong_manifest",
                        "altered_table",
                        "corrupted_wal",
                        "missing_wal",
                    ],
                    "verified": checks.verified,
                    "adapters": LANGUAGES,
                    "refused_without_standby": refused,
                    "source_timeline": receipt.timeline,
                    "restored_timeline": timeline,
                },
                sort_keys=True,
            )
        )


if __name__ == "__main__":
    # Unwind the backup context if a supervisor stops the drill.
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    main()
