# Lose the writer during a commit

A client can get the same `ERR IO` in two different cases. If the link
heals, the original writer can finish replicating the change. If the
writer is fenced first, its replacement may never see that change.
The [drill](../cluster/partition.py) holds requests from C, Go and Rust
inside PostgreSQL and checks the outcome on the surviving writer.

## What runs where

| Host | Before the cut | After promotion | After restore |
| --- | --- | --- | --- |
| A | Writer | Powered off | Powered off |
| B | Synchronous standby | Writer | Fresh standby |
| C | Cascading standby | Synchronous standby | Restored writer |
| Client | Writer connection | TLS traffic generator | Backup source |
| Mac | Controller, NGINX, HAProxy, monitor and three servers | Same | Same |

By default, each Linux guest boots a separate kernel with a private disk,
two virtual CPUs and 384 MiB of memory. The four disks share a read-only
template and one physical storage device. The Mac runs the
[Ethernet switch](../cluster/guests.py) and owns the QEMU processes.
Each run checks the four boot IDs, pins fresh SSH host keys and binds the
[controller](fencing.md) to the original processes. Guest management uses
loopback forwards outside the network under test.

The benchmark client opens a TCP connection per command. An SSH reverse
forward carries the TLS stream to a Unix socket on NGINX. A second Unix
socket connects NGINX to HAProxy. HAProxy uses TCP to reach C, Go and
Rust. The controller retains a separate TCP listener for its checks.
The initial PostgreSQL tunnel runs through the client guest to A.
After promotion, a dedicated SSH connection terminates on B itself.
Its replacement targets C after the restore. Client traffic, counters
and workload control each have a separate SSH connection. PostgreSQL
uses SCRAM. Keep the test network private because the replication links
carry unencrypted traffic.

The small guests run a bounded payload profile. Its largest file is
1 MiB plus 137 bytes. The 64 MiB object limit and the two concurrent
digest slots need separate memory sizing before deployment.

## Build the guest image

Use an Apple silicon Mac with the [cluster build tools](cluster.md),
OpenSSH, `hdiutil`, `qemu-img` and `qemu-system-aarch64` with HVF and user
networking. The trial used QEMU 8.0.2. Each guest has a 16 GiB
virtual disk. The builder checks for 6 GiB free on the template volume.
The drill checks for 16 GiB free under `/tmp` and 8 GiB on each guest root
disk. A pair needs 32 GiB free on the host. Separate log volumes raise
the host minimum to 22 GiB for one lab or 44 GiB for a pair. These
checks cannot reserve free space. Monitor disk use during the run.
Run the commands from the repository root and keep the images in a
private directory outside the checkout.

```sh
lab="$HOME/shard-lab"
umask 077
mkdir -p "$lab"
```

Obtain the ARM64 generic cloud image from
[Debian 13](https://cloud.debian.org/images/cloud/trixie/latest/) and the
[Debian ARM64 UEFI firmware](https://packages.debian.org/trixie/qemu-efi-aarch64).
Verify both files against Debian's release metadata. Put the image and the
firmware package in the directory above as `debian.qcow2` and
`edk2.deb`. Only the preparation guest needs outbound package access.

```sh
bsdtar -xOf "$lab/edk2.deb" data.tar.xz |
  bsdtar -xOf - ./usr/share/qemu-efi-aarch64/QEMU_EFI.fd > "$lab/efi.fd"
python3 -B cluster/image.py --debian "$lab/debian.qcow2" \
  --firmware "$lab/efi.fd" --output "$lab/template.qcow2"
```

The [builder](../cluster/image.py) installs PostgreSQL 17 inside the
guest, drops the default cluster, clears host keys and shuts down before
flattening the image. Reuse that template for subsequent runs. Updating
the Debian image or package index can change the installed patch version.

### Choose a disk and guest configuration

The default uses a writable qcow2 overlay for each guest. To test raw
APFS clones, keep the template on the same APFS volume as the temporary
directories under `/tmp`. Convert once and check the contents before
booting any guests.

```sh
qemu-img convert -f qcow2 -O raw "$lab/template.qcow2" "$lab/template.raw"
qemu-img compare -f qcow2 -F raw "$lab/template.qcow2" "$lab/template.raw"
```

With `--image "$lab/template.raw"`, QEMU gives each guest its own
disk I/O thread and honors flushes with `cache=none`. If cloning fails,
the controller stops the trial without writing to the template.
On raw disks, PostgreSQL skips zero filling and recycling WAL segments.
Reserve space for growth even when the files start sparse.

With `--separate-wal`, each of B and C gets a new 3 GiB raw disk and
a separate QEMU I/O thread for its write-ahead log. Use a raw template
without `--reference`. The guest checks the disk serial, size, root
device, mounts and existing signatures before formatting it as ext4.
PostgreSQL places the log on the new disk when it seeds each replica.
The backup and restored copies keep their logs inside their data
directories.

The controller verifies the log path, `fsync` and full-page writes
before and after the workload. The `disks` report covers client setup
through drain. It includes filesystem activity on each device. A
passing run needs both writes and completed flushes on each log disk.
These counters describe guest I/O. All virtual disks still use one SSD.

With `--separate-wal` and a recorded sustained workload, the controller
samples both guests' root and log disks once a second. It also records
what the standby has written, flushed and replayed. Each connection
uses a separate SSH session. Failed samples and gaps over 2.5 seconds
fail the run. See [replication waits](replication-waits.md) for the
counter definitions and the paired measurements.

Use `--no-ext4-batching` with `--separate-wal` to mount only the log
devices with [`max_batch_time=0`](https://www.kernel.org/doc/html/latest/admin-guide/ext4.html).
This removes the filesystem's delay for grouping synchronous writes.
The controller checks the mount options at setup and on both sides of
the workload. The root filesystem keeps its defaults.

Use `--isolate-dispatch` to add a third virtual CPU to the client guest.
The scheduler runs on CPU 2. Workers and the checkpoint writer retain
CPUs 0 and 1. The client checks each thread at startup and again at
drain. The host still schedules the virtual CPUs. Both controllers
must use the same storage and scheduling options.

The private Ethernet network uses a 9,000-byte MTU to carry large WAL
transfers in fewer frames. The controller checks the data interface on
every guest. The management interface retains its own MTU.

The guest lab uses one HAProxy thread and eight database sessions per
server. Guest writeback starts at 1 MiB of dirty data with an 8 MiB
limit. PostgreSQL uses 8 MiB of WAL buffers, 64 MiB segments and a
one-second standby status interval.
By default, the first committer can wait four milliseconds so that
concurrent transactions share a log flush. A lone transaction pays the
same delay. Use `--commit-delay-us` to vary the [PostgreSQL group commit
delay](https://www.postgresql.org/docs/17/wal-configuration.html) from
0 to 100,000 microseconds. Both controllers must request the same
value. The reference configuration fixes it at zero.
The database still requires `fsync`, full-page writes and synchronous
replay. The SSH tunnels use AES-256-GCM.

For a comparison, use `--reference` with the qcow2 template. This
restores 768 MiB per guest, a 1,500-byte MTU, guest writeback defaults,
automatic WAL buffer sizing, 16 MiB segments and no commit delay. It lets
SSH select its cipher and HAProxy choose the thread count. It uses TCP
between proxies and 32 database sessions per server.
The same client instrumentation and gates run in both configurations.
Both use the corrected one-second standby status interval.
Changing these settings together cannot isolate the effect of one
setting.

## Run the drill

```sh
make ha
python3 -B cluster/partition.py --image "$lab/template.qcow2" \
  --firmware "$lab/efi.fd" > "$lab/smoke.json"
python3 -B cluster/partition.py --image "$lab/template.qcow2" \
  --firmware "$lab/efi.fd" --tenants 10000 --seconds 300 --rate 40 \
  --evidence "$lab/observations" > "$lab/trial.json"
```

Use a fresh evidence directory for every measured trial. A smoke run
without it reports `observations_verified: false` and cannot certify
continuous health. Check the exit status before reading a result. The default run uses
40 tenants and six seconds of traffic. The longer run uses the same
fault sequence. Keep credentials, disks and console logs out of version
control. The controller discards the guests on exit and prints the
decision journals to standard error if a drill raises an exception.

1. Block one request per server on its tenant lock. Drop traffic between A and B
   before releasing the locks. Check that the same three database sessions
   wait for synchronous replication. Expect three failed replies and closed
   routes. A still answers C, so the controller must leave A running.
   Heal the link and find all three changes.
2. Drop replies from A to C. B still receives WAL. A read through the
   proxy must work and the controller must refuse promotion.
3. By default, block three fresh requests, cut replication and isolate A during the
   commit wait. Check both directions to every peer while A is still
   running. The controller confirms power-off before promotion. Verify
   earlier acknowledged writes on B, check the interrupted writes and
   issue new writes through all three servers. None of the three requests
   still waiting for replication should appear on B.
   With A still off, cut the data network between the client guest
   and B in both directions. Verify the dropped frames and read through
   the proxy before restoring the link.

4. Run the [tenant workload](fleet.md) after routing recovers. Check
   TLS replies, deadlines and the session count at every backend. The
   measured interval excludes the fault and recovery phases.
5. [Back up B](restore.md#recover-across-guests) to the client guest,
   close the routes and stop B and C. Recover into a new directory on C,
   check the inventory offline and seed a fresh synchronous copy on B.

Check the published object and resume the partial upload after promotion.
After a restore, the [audit](../cluster/population.py) assembles each
file on the standby in page order and hashes the bytes. It regenerates the
expected payload from the run ID and arrival index, then compares tenant,
length, publication state and digest for every scheduled upload. A restore
can bring back an upload aborted after the backup. Confirm the client's
intent before resuming it.

## Stop the writer without warning

Use a fresh run to compare a guest crash with a live writer that lost
its network. The first two fault checks stay the same. For the final
cut, `--power-loss` kills A's QEMU process without a preceding network
partition. The client receives one more successful write reply just
before the guest stops.

```sh
python3 -B cluster/partition.py --image "$lab/template.qcow2" \
  --firmware "$lab/efi.fd" --power-loss --evidence "$lab/abrupt"
```

The last write follows the controller's replication checkpoint. The
controller checks the exit signal before running the usual fencing
decision. It must still confirm the original process is off, verify
the candidate and witness, promote B and wait for C to apply writes
synchronously. Check `writer_exit_before_decision` and all four receipts
in `confirmed_before_cut`. The recovery timers start just before the
kill. Here `fence_ms` covers confirmation of an earlier exit. The drill
never restarts A from its old disk. This cut checks an acknowledged
write. Use the default partition to interrupt writes during commit.

In the [paired guest crash](../bench/concurrent.json), the controller
verified a read after 11.63 seconds and writes through C, Go and Rust
after 11.70 seconds. Both services ran on the same Mac. Each scheduled
600 workflows across 500 tenants after recovering. Each then restored
a backup and checked its contents.

On independent machines, repeat the cut with a client outside the
failed host. Preserve its receipts, the power controller's confirmation
and both database timelines. Verify that a returning host cannot accept
traffic before rebuilding it from the new writer. Repeat with one ingress
offline, then with only the [archive](site-recovery.md) available. Time
from the last successful reply through the first verified write via the
surviving external route. Record any missing receipts separately.

## Earlier single-service baseline

The [recorded run](../bench/guests.json) used an Apple M3 Max with
36 GB of memory, macOS 27.3, PostgreSQL 17.12 on Debian 13, NGINX 1.27.4
and HAProxy 3.2.29. After promotion, the client scheduled 40 starts per
second for five minutes across 10,000 tenants with 16 workers.
Each upload includes a full download.

| Observation | Result |
| --- | ---: |
| Verified uploads | 12,000 of 12,000 |
| Timed TLS sessions | 96,600 |
| Sessions per backend | 32,200 |
| Upload latency, p50 / p99 | 24.1 / 119.2 ms |
| Writer isolation to verified read | 18.30 s |
| Backup and verification | 17.49 s |
| Restore and service checks | 18.95 s |

Every download matched its original SHA-256 digest. After recovery, the
new standby returned the expected digest and size for all 12,000 files,
covering 943,934,400 bytes.

All three interrupted writes appeared after the replication link healed.
All three were absent after the separate cut that led to promotion. The
replacement retained every acknowledged test write. These observations
cover one injected fault sequence. Measure recovery on your own network
before setting an objective.

## Interpret the result

`cut_to_verified_read_ms` runs from the start of the fault through the first
verified proxy read. It includes the deliberate isolation checks and the
controller's sampling window. `decision.elapsed_ms` starts when the
controller begins observing the full cut. `restore_and_check_ms` starts
after both databases stop and ends after service checks on the fresh
pair. It includes the offline inventory check. The final audit of the new
standby runs separately.

For a single run, pass `--evidence "$lab/sample"` with a fresh output
directory. To run both workloads on the same Mac, follow the
[paired comparison](concurrent.md). Its separate client, proxy and
database records help distinguish lost routing from replication delays.

Each guest shares the Mac's hardware and power supply. The
[ingress test](client-failover.md) and [archive rehearsal](site-recovery.md)
use separate processes on the same machine. Before relying on these
procedures, test independent machines, storage and power, external
routing, and the authority to fence a returning writer.
