# Replication waits at 40 workflows per second

The initial comparison produced one passing pair. In
[nine repeat trials](#repeat-trials-after-promotion) with the same
workload and storage settings, both services passed together
three times. The longest streak was two.

The passing configuration used a 4 ms PostgreSQL commit delay and
disabled ext4 batching on the log disks. In the initial comparison,
only that run had no observed writes from other PostgreSQL processes
on the Mac. We cannot isolate the effect of the filesystem setting.

## What counted as a pass

Each client scheduled 12,000 workflows for 10,000 tenants over
300 seconds. Both services had to finish every workflow, overlap for
at least 270 seconds and recover both datasets from backups. Each
client kept 16 workers and a limit of 32 outstanding workflows. A
start more than 50 ms late counted as a miss. Each command had five
seconds. Each workflow had 15 seconds from its scheduled start.

In each timed run, both controllers stopped their original writers
before timed traffic.
The [test during writer loss](under-load.md#abrupt-writer-loss-during-traffic)
covers a different interval. For each command the client opened a
fresh TLS connection. C, Go and Rust all required synchronous
replay with `remote_apply`.
PostgreSQL retained full-page writes and `fsync`.
The virtual log disks kept write barriers enabled.

## Paired trials

The [measurements](../bench/replication-waits.json) cover the initial
comparison.
Files and Directory count verified workflows. Missed counts
both full queues and late starts. Errors count failures after the
client admitted a workflow. The load column gives the median of the
file controller's one-minute host load readings on this 14-core Mac.

| Run | Commit delay | ext4 batching | Load | Files | Directory | Missed | Errors | Pair |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |
| d4000-1 | 4 ms | Default | 20.64 | 11,304 | 11,518 | 1,175 | 3 | Fail |
| d8000-1 | 8 ms | Default | 12.62 | 11,181 | 11,316 | 1,503 | 0 | Fail |
| d0-1 | 0 ms | Default | — | — | — | — | — | Fail (setup) |
| d0-2 | 0 ms | Default | 14.06 | 11,444 | 11,471 | 1,085 | 0 | Fail |
| ext4-1 | 4 ms | Off | 8.96 | 12,000 | 12,000 | 0 | 0 | Pass |

The first 4 ms trial had 1,133 full queues, 42 late starts and
three empty file replies. Two file probe samples and one route
sample also failed. The errors and failed observations count
separately. All 1,503 misses at 8 ms and
1,085 misses at zero delay came from full queues. In `d0-1` the
directory failed to seed its standby before traffic. The original
error did not preserve the cause. The controller now reports a
bounded reason without logging connection details.

One readiness check expired before the first launch. Five more
expired before we could repeat `ext4-1`. Those five six-minute
checks recorded 150 samples. Host load exceeded 14 in 144 samples,
and compression reached 1 GiB in 57. These counts overlap. Only
three samples were clear and none were consecutive. The controllers
started no guests during these checks.

## Recovery after a full load

A successful pair verified 96,600 file commands and 132,000 directory
commands, evenly divided among C, Go and Rust. After restoration,
the file service checked 12,000 digests covering 943,934,400 bytes.
The directory matched 10,000 tenant generations and found no restored
fleet leases. The table gives the minimum confirmed overlap and
maximum start lateness. Workflow latency includes time in the queue.

| Run | Overlap | Service | Maximum delay | Workflow p95 | Mean writer sync | Host write windows |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| ext4-1 | 299.594 s | Files | 25.99 ms | 105.59 ms | 0.638 ms | 0 of 59 |
| ext4-1 | 299.594 s | Directory | 23.36 ms | 103.72 ms | 0.277 ms | 0 of 59 |

## Repeat trials after promotion

We repeated the `ext4-1` workload on one 14-core M3 Max Mac with
36 GB of memory and one SSD. The service binaries and
[pass criteria](#what-counted-as-a-pass) stayed the same. Both
controllers had to exit successfully. Any monitoring error or gap
over 2.5 seconds in a service or disk trace failed the trial.

For each launch, Files and Directory count successful workflows
by service. Misses and errors combine both clients. A dash means
at least one final controller report was missing.

| Run | Files | Directory | Misses | Errors | Outcome |
| --- | ---: | ---: | ---: | ---: | --- |
| idle-1 | 11,585 | 11,646 | 683 | 86 | Workload failed |
| idle-2 | 12,000 | 12,000 | 0 | 0 | Pass |
| idle-3 | 12,000 | 12,000 | 0 | 0 | Pass |
| idle-4 | 4,916 | 4,915 | — | — | Interrupted |
| idle-5 | 11,977 | 11,985 | 38 | 0 | Workload failed |
| idle-6 | 12,000 | 12,000 | 0 | 0 | Pass |
| idle-7 | 12,000 | 12,000 | — | — | File backup failed |
| idle-8 | 11,847 | 11,824 | 248 | 81 | Workload failed |
| idle-9 | 11,797 | 11,886 | 317 | 0 | Workload failed |

The interruption in `idle-4` ended the streak at two. Both clients
last reported at 123 seconds. In `idle-7`, both workloads finished.
The directory matched all 10,000 tenant generations and cleared the old
leases. The file service's `pg_basebackup` exited with code 1 before
restore. The cause remains unknown. We added
[backup diagnostics](../cluster/guest_restore.py) before `idle-8`.

In `idle-8`, full queues cost the clients 248 starts. Of the 81 errors
after admission, 76 were empty replies and five were backend I/O errors.
Both services recorded gaps of about 3.2 seconds between observations.
The logs cannot establish which unanswered writes committed.

We tightened the checks before launch as the series progressed.
For the two minutes before `idle-9`, the one-minute load average
had to stay at or below 10 and the five-minute average at or below
12. We also required normal memory pressure and observed background
writes of at most 8 MiB/s in each sample.
Memory pressure rose during traffic. Of the 317 missed starts,
285 hit full queues and 32 exceeded the 50 ms start limit.

The host monitor checked for native PostgreSQL processes every five
seconds and found none during the three passing workloads. Sampling
can miss short jobs, hidden processes and databases inside other guests.
Monitoring ended 0.99 seconds before the last client exited in
`idle-8` and 0.34 seconds early in `idle-9`. Both runs had already
failed the workload checks.

## A backup timeout under a controlled pause

The file backup in `idle-7` was still streaming when the concurrent
write finished. Its error output did not survive. We tested one way
a copy can fail at that point by pausing only the WAL receiver in
`pg_basebackup`. The writer disconnects a receiver after five seconds
without feedback. The writer can request a reply before the default
ten-second reporting interval expires.

In a disposable PostgreSQL 17.12 guest, we paused the receiver for
3.2 seconds about 2.25 seconds into streaming. We used the file and
directory copy limits of 64 and 8 MiB/s respectively. For each service,
the sender timed out in all three trials with the default interval.
With one-second feedback, all three copies passed `pg_verifybackup`.
Both settings passed without a pause. In one further test per service,
a 5.55-second pause still caused a timeout with one-second feedback.

Each test included a concurrent insert. These checks isolate a timeout
during a physical copy. They cannot identify the lost error in `idle-7`
or establish that a restored service can serve traffic.

## Where the replies went

In `idle-8`, both proxies withdrew all three servers around the same
time. The gap between commands and application sessions matched the
empty replies on each service. The five `ERR IO` replies came from
commands that reached a server. The totals point to a loss at the
proxy, but they cannot establish the outcome of any individual write.

| Service | Commands | Application sessions | Empty replies | `ERR IO` |
| --- | ---: | ---: | ---: | ---: |
| Files | 95,434 | 95,408 | 26 | 4 |
| Directory | 130,149 | 130,099 | 50 | 1 |

To isolate the routing decision, we paused standby replay and waited for
all application routes to close. On the original TLS path, 160 commands
produced 141 empty replies and 19 broken pipes. HAProxy opened no
application sessions.

The [proxy](../ops/README.md) now directs those requests to a listener
that can only return `ERR NOROUTE`. We tested both services with replay
paused and again with the servers stopped, using TCP and Unix sockets
between NGINX and HAProxy. Each case sent 40 commands per second for
two seconds. All 640 received explicit refusals. No command reached an
application, and recovery checks found no unintended writes.

The benchmark counts each refusal as a failure. A request already in
flight can still lose its reply. Run `make verify-ingress` to check how
the [client](client-failover.md) handles both outcomes.

## A separate transfer run

In a later four-guest run, the file service completed 10,538 of 12,000
workflows. All 84,833 issued commands received replies. Full queues
cost 1,454 starts and eight more missed the scheduling deadline.
The workload failed and the controller skipped restore. Both native
validation suites were running when the pilot began. In the first
minute, 38 of 60 samples showed all 32 slots occupied. By 90 seconds
the client had missed 1,303 starts.

In the final 210 seconds, the client missed 159 starts across 11
one-second intervals. We divided the writer’s WAL sync time by its
sync count in each interval. The median was 10.11 ms per sync in
intervals with misses and 1.60 ms in those without. One interval
reached 11.38 ms per sync without missing a start.

The first sample of the standby’s WAL receiver ended with an
unexpected end of file. That error also failed the observation
check. Its cause remains unknown. The overlap with other tests
leaves the capacity of an idle host unresolved.

## Failures in the local recovery drills

During separate tests on a busy Mac, one file restore stopped when the
concurrent write did not return the expected upload offset. One file
ingress test failed while checking the writes after replay resumed.
In a directory test, at least one direct write during a replay pause
did not return the expected `ERR IO`. Those writes bypassed HAProxy.

A later transfer CI run found one missing write after replay resumed.
We reproduced the symptom in both services by delaying one direct
request for three seconds. The old check counted 47 sessions waiting
for replication. Only 35 held the expected tenant write locks. Readiness
probes can also wait for replication. The CI log cannot establish
whether a late request caused that failure.

The [ingress drill](cluster.md) now checks the tenant locks as well as
the replies. It still requires all 36 writes after recovery. An
`ERR IO` reply alone cannot establish whether a write committed.

## Where progress slowed

The [previous trial](isolation.md#why-the-clients-missed-11199-starts)
lost 11,199 starts. Both clients were already at their 32-workflow
limit on every miss. The new recordings follow a write from the
promoted writer to the standby.

In the first 4 ms trial the file writer had sessions waiting for
synchronous replication in 178 of 300 samples. In 138 of those 178,
the standby had reported writing more data than it had confirmed
flushing. Only 11 showed a gap at replay alone. The directory had
the same pattern.

| During the first 4 ms trial | Files | Directory |
| --- | ---: | ---: |
| Writer samples with a replication wait | 178 | 117 |
| Of those, write ahead of flush | 138 | 84 |
| Of those, replay alone behind | 11 | 1 |
| Standby receiver in `WalSync` out of 300 samples | 128 | 93 |
| Replay process in `RecoveryWalStream` out of 300 samples | 291 | 300 |

The standby reports its own processes on a separate sampling
schedule. The evidence points to delays before the
writer gets flush confirmation. It cannot assign a duration to
network transit, storage or the standby's reply.

## What else was writing to disk

All eight guests used the same SSD on a 36 GB M3 Max Mac. Other
PostgreSQL processes also ran directly on macOS. In the first 4 ms
trial, both virtual log disks slowed down in the same five-second
windows as those host writes. Any positive increase in the
observed write counter qualified.

| Service | Host writes observed | Windows | Writer flush | Standby flush | PostgreSQL sync | Sessions waiting |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Files | Yes | 49 | 2.667 ms | 2.299 ms | 7.694 ms | 4.2 |
| Files | No | 10 | 0.082 ms | 0.076 ms | 0.893 ms | 0.4 |
| Directory | Yes | 49 | 2.456 ms | 3.105 ms | 3.035 ms | 2.0 |
| Directory | No | 10 | 0.090 ms | 0.075 ms | 0.328 ms | 0.1 |

Each cell gives the median of the window averages. PostgreSQL sync
time comes from the writer's WAL statistics. Sessions waiting counts
the service sessions in `SyncRep`. A guest block flush can cover
several writes. The timings measure different operations and cannot
be added.

Across the three completed trials with default ext4 settings, the
clients missed 3,763 starts. The windows with observed host writes
accounted for 3,507 misses in 43,998 scheduled starts. The windows
with no observed writes had zero misses in 26,800 starts. The
first and last partial windows contained the remaining 1,202
starts. The clients missed 181 at the start of the 8 ms trial and
75 at the end of the 4 ms trial. All counted toward the result.

The miss rate did not rise steadily with write volume. At a cutoff
of 5 MB/s, the higher group missed 1,458 of 33,598 starts (4.3%).
The lower group missed 2,049 of 37,200 (5.5%). Guest flush times
tracked the misses more closely. For files, the median standby flush was 2.73 ms
in windows with misses and 1.88 ms in windows with host writes
but no misses. For the directory those times were 3.76 and 2.93 ms.

The host sampler read cumulative write counters from accessible
processes at both ends of each window. It could miss short-lived
processes and processes it lacked permission to inspect. We aligned
complete windows to the nearest one-second client checkpoints
within a second of each boundary. Adjacent windows share a workload.
CPU load, memory pressure and disk activity can change together.
These comparisons cannot isolate the effect of any one process or
filesystem setting.

## When all three file routes went down

At 298.93 seconds after the file controller launched the client in
`d4000-1`, the router reported all three backends down. Each backend's
probe timeout counter had increased by one. The replication sample
at that point showed no sessions waiting. A second earlier, six
sessions had been waiting and the reported replay gap was 883,856
bytes.

The client counted three empty replies between seconds 298 and 299.
At the end of the schedule, all 32 workflow slots were
still occupied. The last workflow finished at 303.63 seconds. During
that drain, one sample showed 17 sessions waiting for replication.
The directory also filled its queue. Its monitors recorded no
failed probes or route changes.

The service guard in [the schema](../cluster/schema.sql) can refuse a
request if three sessions are waiting for synchronous replication
and their queries started over two seconds ago. That age includes
other work. A tenant lock can consume part of the two seconds
before the replication wait begins. In that file run the oldest
waiting query we sampled was 1.22 seconds old during arrivals
and 1.69 seconds during drain. The longest file command took
2.33 seconds including client and network time. The client
recorded no explicit `ERR IO` replies. The samples cannot tell us
which component closed those three connections.

The pilot `d4000-1` used a case-sensitive filter that missed
writer I/O events such as `WalSync`. Its writer I/O waiter count
is missing in the summary. The standby event and writer timing
counters came from separate queries. Later trials used a
case-insensitive filter.

## Reading the traces

The writer records service sessions waiting for synchronous replication,
log I/O, lightweight locks on the write-ahead log (WAL) and other locks.
Each count describes a snapshot. A long query might have spent only
part of its lifetime in a replication wait.

The [writer's replication view](https://www.postgresql.org/docs/17/monitoring-stats.html#MONITORING-PG-STAT-REPLICATION-VIEW)
reports the last position sent and the last three positions reported
by the standby. A gap between write and flush means the writer has
heard about more written data than flushed data. The reply itself
takes time to arrive. Use the standby trace to check what the receiver
was doing.

| Recording | What to compare |
| --- | --- |
| `replication.jsonl` | Sent, written, flushed and replayed positions, waiter counts and cumulative WAL timing |
| `disk-receiver.jsonl` | Standby progress between samples and the receiver and replay processes' wait events |
| `disk-b.jsonl`, `disk-c.jsonl` | Separate root and WAL write and flush counters on writer B and standby C |
| `probes.jsonl` | Authenticated operations outside the client queues |
| `client.log` | Outstanding workflows, missed starts and failures after admission |

Each host, replication, probe and route sample records the time spent
writing and flushing the previous observation in `previous_write_ms`.
The first sample has no preceding write. The summary's `max_write_ms`
also covers the last flush. Flushing the stream hands data to the
operating system. Confirm durability separately. Compare the write
time with the read duration and the gap between samples. The same
2.5-second gap limit applies.

Compare each standby position with its own previous value. The
receiver and replay process can advance between reads within a row.
For each disk, divide the increase in flush milliseconds by the
number of completed flushes in the interval. An interval with no
flushes has no average. These guest counters include virtual device
and scheduling costs. They cannot establish persistence during a
physical power failure.

The controller uses its monotonic clock for all sample series and
both ends of each client invocation. Subtract the client duration
from the controller's end time to bound the latest possible start.
The earliest is the invocation time. Our analysis uses the midpoint,
assuming that the clocks run at the same rate. Bins near an interval
boundary can differ by a sample.

## Repeat the comparison

Build both services. Follow the [guest setup](hosts.md#choose-a-disk-and-guest-configuration)
to prepare a raw image and define [`paired_trial`](concurrent.md#compare-arrival-rates)
in the same shell. Keep the other service's checkout at the matching
revision. Each launch creates a new evidence directory. In these trials
the directory controller started four seconds after the file controller.
To reproduce that offset, insert `sleep 4` just after `left=$!` in
`paired_trial`. The two clients still wait for each other at the
workload barrier. The host process sampler ran separately. The commands
below repeat the workload and record the guest and client traces.

```sh
image="$lab/template.raw"
run_pair() {
    python3 -B "$files/cluster/host_readiness.py" || return 1
    paired_trial --power-loss --separate-wal --isolate-dispatch \
        --tenants 10000 --rate 40 --seconds 300 --workers 16 "$@" || return 1
    python3 - "$run" <<'PYTHON'
import json
import sys
from pathlib import Path

for name in ("transfer", "directory"):
    path = Path(sys.argv[1]) / name / "result.json"
    report = json.loads(path.read_text())
    work = report["workload"]
    if not (report["pair_completed"] and work["passed"] and work["ok"] == 12000):
        sys.exit(f"{name} failed")
    if set(work["observations"]) != {"probes", "replication", "routes", "host"}:
        sys.exit(f"{name} missing service observations")
    if set(work["disk_samples"]) != {"b", "c", "receiver"}:
        sys.exit(f"{name} missing storage observations")
    for row in [*work["observations"].values(), *work["disk_samples"].values()]:
        if row["errors"] or row["samples"] < 299 or not 0 <= row["max_gap_s"] <= 2.5:
            sys.exit(f"{name} incomplete observations")
PYTHON
}

repeat_pairs() {
    for trial in 1 2 3; do
        printf 'Pair %s of 3\n' "$trial"
        run_pair --commit-delay-us 4000 --no-ext4-batching || return 1
    done
}
repeat_pairs
```

Use `run_pair --commit-delay-us 4000` for the default ext4 comparison.
Change only the delay to test 0 or 8,000 microseconds. Retain every
attempt. If [preflight](isolation.md#repeat-the-test) expires, no guest
has launched. Once a launch starts, a setup failure, an interrupted
run or a missing restore prevents a pass. A passing pair requires both
controllers to exit successfully and both reports to show
`pair_completed`.
