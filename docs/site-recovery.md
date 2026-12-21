# Recover uploads after the archive falls behind

A client aborts an upload after the archive stops receiving changes.
Restoring the last complete log segment brings the unfinished upload back.
The recovery operator needs the client's abort receipt to distinguish it
from an upload that should resume.

## Run the rehearsal

Use the [replicated build](cluster.md#try-a-writer-failure) and the
[backup tools](restore.md#run-the-drill). Include `pg_receivewal` from
the same PostgreSQL installation on `PATH`. Run as an unprivileged user.

```sh
make ha
python3 -B cluster/site_recovery.py
```

The [drill](../cluster/site_recovery.py) creates two private directories
on one machine. It starts [`pg_receivewal`](https://www.postgresql.org/docs/16/app-pgreceivewal.html)
before the base backup. The receiver flushes the write-ahead log (WAL)
as it arrives. The source waits for its designated standby to apply each
write and can acknowledge a client while the archive lags.

After verifying the backup, the controller issues a write and closes
the WAL segment containing it. A named recovery point goes into the next
segment. The drill uses a fresh database on timeline 1 and restores only
complete segments through the named point. Recovery across prior timeline
changes also requires the corresponding history files.

This short run uses no replication slot. If a receiver falls behind,
the source can recycle WAL before the receiver fetches it. For continuous
archiving, provision a [physical replication slot](https://www.postgresql.org/docs/16/warm-standby.html#STREAMING-REPLICATION-SLOTS),
set a retention budget with `max_slot_wal_keep_size` and monitor slot
status and free space. A lost segment can require a new base backup.

## Interrupt the archive

The client records a successful operation in a journal outside the
source directory. Once the receiver has flushed the change to a
`.partial` file, the controller kills the receiver. The client records
another successful operation before shutdown. The test client syncs each
journal entry and syncs the parent directory when it creates the file.
The servers provide no off-site receipt store.

The controller stops every source database and removes the source
directory. It verifies the backup and archived segment digests before
PostgreSQL [pauses replay](https://www.postgresql.org/docs/16/runtime-config-wal.html#RUNTIME-CONFIG-WAL-RECOVERY-TARGET)
at the target. The controller forces an immediate restart while paused.
Both attempts must stop at the recorded log position with identical data.
A missing or altered journal blocks promotion.

After promotion, the controller resets the temporary recovery settings,
restarts the database and checks that `restore_command` and
`recovery_target_name` are empty. It reconciles the receipts before
starting the servers.
Reads and writes must fail until a new synchronous standby joins.

Separate restore attempts omit a required segment, damage a WAL header
and flip a byte inside a known record payload. `pg_ctl` can report
success as soon as replay starts. Each damaged copy must stop with a
PostgreSQL log entry that says recovery ended before the target. Any
unrelated failure invalidates the run.

## Decide which uploads can resume

The [file checks](../cluster/site_receipts.py) compare every tenant,
digest, byte count and publication flag against the expected inventory.
They verify that an empty file has no pages and hash the stored bytes
of each prefix in page order. A client cannot inspect those bytes with
`GET` until publication.

The partial segment contains a new publication. The source later
acknowledges an abort after the receiver stops. Both operations fall
outside the recovery point. The drill removes the cancelled prefix
offline and checks that all three servers hide both objects. A second
tenant has the same digest and prefix. The drill checks its bytes on
the writer and fresh standby, and its offset through each server.

Another upload began after the base backup. The recovered server must
report an offset of 65,537 bytes. C, Go and Rust append successive chunks.
Each server must return the complete file and the three bytes starting
at offset 65,535, across the page boundary. The fresh standby must
recompute the digest.

Keep a separate record of aborts and publications in a deployment.
A missing publication needs a trustworthy copy of the bytes. If the
origin of an older prefix is uncertain, leave it quarantined.

## Interpret the result

Require a zero exit status and the final JSON report.
`acknowledged_in_partial` names the change excluded by the decision to
use complete segments. `acknowledged_after_disconnect` names the change
that never reached the receiver. Both operations received complete
replies. The drill leaves no pending requests at shutdown.

`marker_to_cut_ms` measures the time between confirmation of the named
recovery point and the start of source shutdown. `archive_disconnect_to_cut_ms`
starts later, when the receiver exits. Asynchronous shipping places no
upper bound on how many acknowledged writes a real outage could lose.

Both recovery timers start when the controller begins shutting down
the source. `cut_to_verified_replay_ms` ends at the first offline inventory
check. `cut_to_proxy_write_read_ms` includes the forced restart and new
standby, ending when a read through HAProxy confirms a new write.
The report breaks out the time spent repeating the recovery check
(`forced_restart_and_recheck_ms`) and testing refusals before the
standby joins (`refusal_checks_ms`).

The source and recovery copy share a disk, network and power supply.
For a regional test, store backups and WAL independently, fence the old
site before promotion and repeat the checks with its network unreachable.
Include detection, archive retrieval and client rerouting in the timing.
