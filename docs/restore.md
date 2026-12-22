# Restore a file transfer shard

An upload can move backwards after a restore. A client that received a
successful reply after the recovery point might find a shorter prefix,
an earlier upload it had aborted or no object at all.

## Run the drill

Build the [replicated servers](cluster.md#try-a-writer-failure). Put
`pg_verifybackup`, `pg_waldump` and `pg_controldata` on `PATH` alongside
the other tools from the same PostgreSQL installation. Run as an
unprivileged user with space for several database copies in `/tmp`.

```sh
make ha
python3 -B cluster/restore.py
```

The [drill](../cluster/restore.py) creates a disposable cluster on private
Unix sockets. It takes an online base backup with streamed write-ahead
log (WAL) and checks that PostgreSQL is still copying files before and
after a service write. It records a later change after the backup ends,
then removes the entire source cluster.

Verification must reject an unexpected cluster identifier or manifest
digest. On a disposable copy the drill flips one byte in a service table,
damages a WAL page header and removes WAL. Each fault must fail
verification independently.

The drill discards an obsolete standby setting in `postgresql.auto.conf`
on a separate verified copy. It replays the bundled WAL to the first
consistent recovery point and checks the new timeline, listener, quota
and standby configuration. C, Go and Rust must each return `ERR IO` for
a read and a write before a fresh synchronous standby joins.

The [service checks](../cluster/restore_checks.py) read a published
object and find an unfinished upload at byte 65,537, just past a page
boundary. An abort and a new object written after the backup must both
be absent. A second account in the same tenant finishes the upload by
sending successive chunks through C, Go and Rust. All three servers must
return the exact bytes of both objects and hide them from another tenant.
The standby recomputes both digests.

The JSON result includes `backup_ms` with copying capped at 8 MiB/s to
exercise concurrent writes. `restore_and_check_ms` covers the local copy,
verification, startup, standby creation and service checks. It excludes
archive retrieval, operator response and traffic changes. Measure those
separately during a recovery rehearsal on your own infrastructure.

## Recover across guests

The [partition drill](../cluster/partition.py) also exercises
[recovery](../cluster/guest_restore.py) after the workload. With A
fenced, the client guest receives a physical backup from B over the
private network. It checks the manifest and WAL. The controller closes
the writer route, waits for the proxy to withdraw all backends and
stops both remaining database instances.

Two pinned SSH sessions relay the backup to an empty directory on C.
The controller verifies the copy against the original cluster identifier
and manifest digest. C recovers on a new timeline with TCP disabled.
The controller checks that the client guest cannot connect and inspects
the recovered data over a local socket. It completes the offline checks,
rotates the standby password and restarts C with the private listener.
B joins from a fresh copy of C. Both old data directories stay offline.

The backup's WAL receiver reports progress every second. The writer
still disconnects a receiver after five seconds without a reply. When
a stream breaks, the controller checks the writer log for a timeout
on the sender that created the temporary replication slot. Without
that match, a broken stream alone cannot establish a sender timeout.

If the service write goes unconfirmed, the guest drill waits for
the copy to finish or reach its existing 300-second limit. It reports
both errors if the copy fails too. The native drill stops its local
copy and WAL receiver on failure. Neither drill retries the write.

The result records the database size and the backup rate limit.
`restore_and_check_ms` here starts after both instances stop. It includes
retrieval and the wait for healthy routes. The client and backup share
a guest and all guests share one physical host. Rehearse loss of a host
separately with your actual storage and network.

## Prepare a recovery copy

A physical backup includes every database and role in the PostgreSQL
cluster. Use a dedicated cluster per shard. Keep the current account
manifest and deployment configuration separately so a rollback cannot
silently restore revoked access.

1. Record the shard, cluster identifier from `pg_control_system()`, server
   major version and backup ID in a protected inventory. Use a dedicated
   replication login and an empty, private destination for
   [`pg_basebackup`](https://www.postgresql.org/docs/18/app-pgbasebackup.html).
   Stream WAL with `-X stream` and request `--manifest-checksums=SHA256`.
2. Record the SHA-256 digest of `backup_manifest`, timeline and WAL range
   alongside the backup ID. Protect the inventory independently. Keep
   encrypted copies and the keys needed for recovery in separate failure
   domains. Monitor backup age, archive gaps and the last successful restore.
3. For recovery beyond the base backup, retain an unbroken
   [WAL archive](https://www.postgresql.org/docs/18/continuous-archiving.html)
   through the intended target. The [archive drill](site-recovery.md) recovers
   beyond the backup and compares the restored state with client receipts.
   The other two drills use the WAL bundled with the base backup.

## Reopen the shard

1. Restore to an empty path on an isolated host. Keep client traffic and
   outbound replication blocked. Match the inventory against the manifest
   digest and `pg_controldata` identifier. Run
   [`pg_verifybackup`](https://www.postgresql.org/docs/18/app-pgverifybackup.html)
   with WAL parsing enabled. Review configuration, recovery signals,
   tablespace paths and archive destinations before startup. Verification
   alone cannot establish that the contents are safe to run.
2. Confirm the recovered timeline, replay target, database roles and
   `transfer.policy` limit.
   [Fence the old writer](cluster.md#recover-a-failed-writer) before
   cutover. Seed a new synchronous standby from the recovered writer
   and verify its identity and replay progress.
3. Compare known object digests and staged offsets with client records.
   Reconcile any aborts after the recovery point before allowing an
   older upload to resume.
4. Probe all three servers with the current account manifest.
   Read a known object and verify its digest. Resume a test upload
   from the offset returned by `STAT`. Confirm another tenant cannot read
   either object. Ask clients to check `STAT` before retrying a write.
   Check [replication and proxy metrics](../ops/README.md) before
   restoring traffic. If any check fails, keep ingress closed.
