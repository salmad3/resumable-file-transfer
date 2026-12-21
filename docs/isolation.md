# Storage and scheduling at 40 workflows per second

Both services met every requirement in one of 11 complete paired
trials. In the final run the clients missed 2,373 of 24,000 starts.
Full queues accounted for 2,371 misses and late scheduling for two.
All 21,627 admitted workflows succeeded. The [follow-up trials](replication-waits.md)
track progress on both sides of replication and compare flush times
with other writes on the Mac.

## Why the clients missed 11,199 starts

In [trial 7](under-load.md#traffic-after-promotion) the file client
skipped 6,239 starts and the directory client skipped 4,960. Each
client already had 32 workflows outstanding at every missed start.
The file scheduler was at most 10.29 ms late and the directory
scheduler at most 15.37 ms late. Both stayed within the 50 ms limit.
Once admitted, a workflow could still wait for a worker. At the 95th
percentile, that wait reached 1.48 s for files and 1.32 s for handoffs.

Between seconds 139 and 154, the file client reported three or four
workflows outstanding at each checkpoint. The directory client
reported four or five. Neither missed a start in that interval.
Sync time is the change in PostgreSQL log sync time divided by the
number of syncs on the promoted writer.

| Seconds | File sync | Directory sync | File misses | Directory misses |
| --- | ---: | ---: | ---: | ---: |
| 120–135 | 15.50 ms | 5.15 ms | 280 | 220 |
| 139–154 | 0.72 ms | 0.33 ms | 0 | 0 |
| 160–175 | 32.13 ms | 11.36 ms | 454 | 429 |

The clients and database samplers use independent clocks. The intervals
line up approximately. A slow sync can hold a worker while PostgreSQL
waits for durable writes and replay. The observations cannot identify
one physical device or process as the cause.

## What changed

The [guest drill](hosts.md#choose-a-disk-and-guest-configuration) gives
the promoted writer and its standby separate virtual disks for their
write-ahead logs. Each disk has its own I/O thread. PostgreSQL keeps
`fsync` and full-page writes enabled. The C, Go and Rust adapters
request `remote_apply`. The [database function](../cluster/schema.sql)
checks that setting on every call.

The load generator sends [checkpoints](checkpoints.md) through a
dedicated thread. With dispatch isolation, two virtual CPUs remain
available for workers and a third runs the scheduler. The guest kernel
and SSH can still use those CPUs. Adding capacity and pinning threads
together prevents a direct estimate of the effect of pinning alone.

## Paired results

Each client scheduled 12,000 workflows for 10,000 tenants. Files and
handoffs count verified workflows. The failure columns combine both
services. Full and Late count starts missed because the queue was full
or the scheduler missed its deadline. Errors count failures after
admission. A pass also requires complete observations, matching route
counts and successful recovery of both datasets.

| Run | Layout | Files | Handoffs | Full | Late | Errors | Pair |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| isolated-1 | Two CPUs, pinned | 11,065 | 10,762 | 1,905 | 226 | 42 | Fail |
| recycle-1 | Recycled segments, pinned | 8,882 | 8,800 | 5,697 | 0 | 621 | Fail |
| disk-1 | Recycled segments, shared CPUs | 10,498 | 10,561 | 2,739 | 0 | 202 | Fail |
| pinned-1 | Shared data disk, pinned | 10,693 | 10,989 | 2,318 | 0 | 0 | Fail |
| cache-1 | Writeback, pinned | 9,685 | 11,294 | 2,040 | 0 | 981 | Fail |
| sparse-1 | Separate logs, pinned | 11,930 | 11,945 | 125 | 0 | 0 | Fail |
| sparse-2 | Separate logs, pinned | 12,000 | 12,000 | 0 | 0 | 0 | Pass |
| sparse-4 | Separate logs, pinned | 11,998 | 11,999 | 0 | 3 | 0 | Fail |
| dispatch-1 | Separate logs, 1 ms | 10,047 | 10,280 | 3,638 | 35 | 0 | Fail |
| direct-1 | Synchronous writes, 1 ms | 11,624 | 11,664 | 712 | 0 | 0 | Fail |
| accept-1 | Final layout | 10,680 | 10,947 | 2,371 | 2 | 0 | Fail |

All runs except `pinned-1` used separate log disks. The first run
pinned all workers to one virtual CPU. Later pinned runs kept two
worker CPUs. The `disk-1` clients shared two CPUs between workers
and the scheduler. PostgreSQL initialized and recycled log segments
in `recycle-1`, `disk-1` and `cache-1`. With the host page cache
enabled in `cache-1`, the file monitor recorded
33 probe errors, 31 route errors and 11 replication sampling errors.

The final layout uses sparse segments and `cache=none`. Host activity
varied between runs, so compare queue timing with log writes and flushes
in the [service measurements](../bench/isolation.json).

Two more attempts failed before we could collect final totals. During
setup, a padded device number stopped the disk identity check before
formatting. The guest now reads unpadded numbers. In `sparse-3` the file
client's SSH connection timed out and the directory journal ended
before drain. The Mac's one-minute load average reached 503. Before
the interruption the clients recorded at least 6,464 missed starts
and 570 failed workflows.

In `sparse-2` the clients overlapped for at least 299.64 seconds.
Each implementation served 32,200 file commands and 44,000 directory
commands. The restore verified 12,000 digests over 943,934,400 bytes,
matched 10,000 resident generations and left no old fleet leases.

In `sparse-4` neither queue filled. The file scheduler first missed
at slot 8,578 and the directory at slot 8,583. They were 62.46 ms and
61.62 ms late with 9 and 16 workflows outstanding. Every admitted
workflow succeeded. Both controllers withheld a pass.

With a 1 ms Python thread switch interval in `dispatch-1`, both clients
first missed the scheduling deadline near second 117. File transfer was
already 64.6 ms late at wakeup. The directory woke 14.9 ms late and
spent another 56.5 ms in the completion scan. Both queues had 32
outstanding workflows. A thread can lose CPU time during either phase.

In `direct-1`, PostgreSQL used [synchronous writes](https://www.postgresql.org/docs/17/runtime-config-wal.html)
on the log disks. In this mode, PostgreSQL [includes sync time in
write time](https://www.postgresql.org/docs/17/monitoring-stats.html#MONITORING-PG-STAT-WAL-VIEW).
Both clients first skipped a start at slot 7,061, 176.525 seconds
into the schedule. All 712 missed starts fell in the next 13 seconds.
The file monitor recorded one probe error and one route error.

In `accept-1` we kept `fdatasync` and the default Python thread switch
interval. The client [measures wakeup delay and time spent collecting
completions](fleet.md#separate-the-scheduler-from-workers) separately.
The host passed the preflight below before `sparse-4` and each later run.

In `accept-1` the first queue misses came 17.2 seconds into the file
schedule and 17.325 seconds into the directory schedule. Each
scheduler made that decision less than 2 ms late. Both services
missed starts in 24 of the 31 five-second intervals where either
client fell behind. File log syncs averaged 6.94 ms
and directory log syncs averaged 3.01 ms. In the passing run they
averaged 0.57 ms and 0.26 ms.

## What the probes saw

The authenticated probes bypass the client queues. The table shows
median probe time across C, Go and Rust and the mean number of
service sessions waiting for synchronous replication. Both come from
[monitor samples](../cluster/observations.py) during the first 300
seconds from each service's first database sample.

| Run | File probe | Directory probe | File sessions waiting | Directory sessions waiting |
| --- | ---: | ---: | ---: | ---: |
| trial-7 | 52.35 ms | 22.34 ms | 5.12 | 3.27 |
| sparse-2 | 6.35 ms | 5.88 ms | 0.65 | 0.38 |
| sparse-4 | 6.74 ms | 6.19 ms | 0.79 | 0.51 |
| accept-1 | 28.56 ms | 16.68 ms | 4.13 | 2.48 |

The probes slowed down in both runs with frequent queue misses. In `sparse-4`
probe times stayed close to the passing run even though both
schedulers missed deadlines. Isolating the scheduler still leaves
workers waiting for the writer and its standby.

## Repeat the test

Build both services and prepare a [raw image](hosts.md#choose-a-disk-and-guest-configuration).
Define [`paired_trial`](concurrent.md#compare-arrival-rates) with the two
checkout paths. Run the following in the same shell.

```sh
repeat_pair() {
    for run_number in 1 2 3; do
        printf 'Pair %s of 3\n' "$run_number"
        python3 -B "$files/cluster/host_readiness.py" || return 1
        paired_trial --power-loss --separate-wal --isolate-dispatch \
            --tenants 10000 --rate 40 --seconds 300 --workers 16 || return 1
    done
}
image="$lab/template.raw"
repeat_pair
```

Before each launch the Mac must record two consecutive 12-second
intervals with no swapouts, less than 1 GiB of page compression and
a one-minute load average no higher than the logical CPU count. If
the host stays busy for 30 intervals, the check exits without launching
a trial. Once the pair starts, every arrival counts even if the host
stalls. Keep every attempt, including any directory without a final
report.

Both controllers stop the original writer guest before timed traffic,
so the test covers service after promotion. All guests share one Mac,
SSD and power supply. The [live writer test](under-load.md#abrupt-writer-loss-during-traffic)
covers commands in flight when the writer stops.
