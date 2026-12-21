# Failover under load

Both clients schedule 40 workflows per second. The sustained guest and
ingress tests run for five minutes with 10,000 tenants per service. The writer
crash test runs for two minutes with a fresh tenant for every arrival.

The current clients start 16 workers without sending warmup traffic.
At most 32 workflows can be outstanding, including those already running.
Every command opens a fresh TLS 1.3 connection. An arrival more than
50 ms late, a full queue or one incorrect reply fails the trial.
The client records the first missed slot for each cause. Dispatch time
includes the wait for a worker.

The [storage and scheduling trials](isolation.md) follow up on the
11,199 missed starts in trial 7. They use the same workload and limits.

## Measured limits

The closest guest runs in this series missed six starts across the
pair. Traffic continued through ingress replacement, but every
five-minute ingress trial failed at least one check. A sudden writer
stop interrupted commands even when recovery preserved every
acknowledged change.

## Where the queue filled

The [original paired test](concurrent.md#missed-starts-at-40-per-second)
missed 3,181 starts. In the first follow-up, PostgreSQL reported 11,749
writes caused by full WAL buffers on the file writer. With 8 MiB of
buffers in the next run that counter stayed flat. Both queues still
filled within 17 seconds, well before the first measured checkpoint.

In the second guest run, five-second windows with at least nine
misses averaged 5.09 ms per log sync on the file writer and 4.19 ms on the directory
writer. Windows with no misses averaged 1.07 and 0.80 ms. Each window contributes equally
to those means. The client and database sample at different
instants, so the windows give an approximate comparison.

The fourth and fifth guest runs recorded 200,452 and 73,018 log syncs across
both writers. The fifth allowed a four-millisecond wait before a flush,
even for a lone committer. It also changed file cleanup and ran under
lower host load. The comparison cannot assign the improvement to one
setting.

At the 221-second checkpoint in the fifth run, both clients reported
two late slots apiece. At 252 seconds only the file client reported a
full queue. A larger queue would leave those earlier late starts
unresolved.

### Traffic after promotion

Each service scheduled 12,000 workflows in five minutes. Missed starts
combine the two services. A submitted workflow can also fail after it
starts. A passing pair must finish both restores.

| Run | Files verified | Handoffs verified | Missed starts | Of which late | Pair |
| --- | ---: | ---: | ---: | ---: | --- |
| trial-1 | 11,712 | 11,729 | 559 | 170 | Fail |
| trial-2 | 11,204 | 11,196 | 1,600 | 54 | Fail |
| trial-3 | 11,782 | 11,743 | 475 | 39 | Fail |
| trial-4 | 11,979 | 11,983 | 38 | 5 | Fail |
| trial-5 | 11,996 | 11,998 | 6 | 4 | Fail |
| trial-6 | 11,997 | 11,997 | 6 | 6 | Fail |
| trial-7 | 5,701 | 7,040 | 11,199 | 0 | Fail |

The first run used 768 MiB guests. The second used 384 MiB and larger
WAL buffers. The third switched to raw disks. Later runs used fewer
replay markers, then grouped log flushes. From the sixth run onward the
private network used a 9,000-byte MTU. Both clients created all worker
threads before the first slot.

In the sixth run each client verified 11,997 workflows. Both missed
three slots on the scheduler and neither filled its queue. At the first
miss, each had five workflows outstanding. The delays were 74.6 ms for
files and 99.2 ms for the directory. The route counters matched 96,575
and 131,967 commands respectively. All four monitors stayed healthy.
Both controllers skipped backup after the workload failed.

In the seventh run, the controller stopped the writer guest
after an acknowledged write, before the promotion and timed traffic.
Use `--power-loss` on both commands to select this drill. Terminating
a guest process leaves the physical host and its storage running.

The seventh run lost 11,199 starts to full queues. Neither scheduler
crossed its 50 ms limit. The separate host timer also stayed within
the limit. File log syncs averaged 13.84 ms across the run, up from
0.75 ms in the fifth trial. The file monitor recorded two unhealthy
probe samples and one unhealthy route sample. Sixty commands received
empty replies. The directory completed every admitted workflow.
Across 37 five-second intervals late in that run, the median host
disk transfer rate was 170 MB/s. The sample includes other applications.
The two trials differed in host activity and fault sequence, so they
cannot establish the effect of a writer crash on storage latency.

### Ingress replacement during traffic

| Run | Files verified | Handoffs verified | Missed starts | Of which late | Pair |
| --- | ---: | ---: | ---: | ---: | --- |
| ingress-1 | 11,909 | 12,000 | 91 | 0 | Fail |
| ingress-2 | 11,999 | 11,997 | 4 | 4 | Fail |
| ingress-3 | 11,983 | 11,992 | 25 | 15 | Fail |
| ingress-4 | 11,546 | 11,920 | 491 | 164 | Fail |
| ingress-5 | 9,174 | 9,227 | 5,334 | 2,238 | Fail |
| ingress-6 | 11,958 | 11,976 | 66 | 45 | Fail |

The second run missed four starts, all late. In the fourth, the file
standby fell 46,800,840 bytes behind the sender at one sample. That
run tried 64 MiB file log segments. The native lab went back to 16 MiB.
The fifth lost routes and monitoring samples while the Mac's one-minute
load average exceeded 450. Each client recorded 1,119 late arrivals.
The sixth used the same commit grouping as the guest trials.

In the sixth run, the first survivor replies arrived 5.58 ms and
8.07 ms after withdrawal for files and directory respectively.
The survivors handled traffic without the original stacks for about
135 seconds. Every backend served more than 14,000 commands in that
interval. Both clients first missed slot 6,521, about 163 seconds
after the start. They later filled their queues. Both services failed
before the standby inventory check.

A separate process on the Mac waited for a clock tick every 25 ms
without issuing requests. Its longest delay was 10 ms. The clients
missed deadlines while this timer kept up. That comparison leaves
several possible explanations, including scheduling delays specific
to the clients, runtime contention and storage stalls.

All runs used one Apple M3 Max with 36 GB of memory. Every guest shared
the Mac's CPU, storage and power supply. These tests cannot establish
behavior after loss of a physical host or site. The [measurements](../bench/under-load.json)
include failed runs and local results from this service.

### Abrupt writer loss during traffic

Each run scheduled 4,800 workflows per service. Every row below failed
the availability check. All backend I/O errors came from workflows
that overlapped the switch. Missed starts count separately. The last
column measures time from the stop request to the first completion
of a successful workflow that started on the new route.

| Run | Service | Verified | Missed starts | I/O errors | First completion |
| --- | --- | ---: | ---: | ---: | ---: |
| writer-1 | Files | 4,773 | 6 | 21 | 545 ms |
| writer-1 | Directory | 4,789 | 0 | 11 | 317 ms |
| writer-2 | Files | 4,783 | 0 | 17 | 492 ms |
| writer-2 | Directory | 4,787 | 0 | 13 | 377 ms |
| writer-3 | Files | 4,754 | 18 | 28 | 747 ms |
| writer-3 | Directory | 4,778 | 6 | 16 | 433 ms |

The second run had three workflows in flight per service when the
controller requested shutdown. Both clients made every scheduled
start. Although the monitors recorded no failures, the clients saw
30 errors between one-second samples.

The final run compared both databases concurrently after replay.
File transfer recovered 4,755 publications from 4,754 successful
workflows. The extra publication belonged to a client that received
a successful publish reply before a later read failed. The file audit
also found two partial uploads. The directory audit matched both
surviving lease generations and all 4,800 resident entries.

In all three runs each promoted writer matched its standby. The
audits found no state inconsistent with the recorded replies. When
a reply was missing, either of two adjacent states could be valid.

### Backup coverage

The first seven guest trials stopped before backup. A separate
functional test ran for 12 seconds at five starts per second. It
restored all 60 file digests over 4,719,672 bytes. The directory
matched 50 resident lease generations before recovery and verified
that no old fleet lease remained afterward. A [later trial](isolation.md#paired-results)
verified both restores with 10,000 tenants per service.

## Reproduce the guest test

Prepare the [raw disk](hosts.md#choose-a-disk-and-guest-configuration).
Use [`paired_trial`](concurrent.md#compare-arrival-rates)
with `image="$lab/template.raw"`. A pair must agree on the drill,
disk format, configuration and workload. Each controller fences the
old writer and promotes its standby before accepting timed traffic.

```sh
paired_trial --tenants 10000 --rate 40 --seconds 300 --workers 16
```

Each service that passes the workload can start a backup after the
other client drains. Check both exit codes and `pair_completed`. One
successful restore cannot certify the pair.

## Reproduce the native tests

Build both checkouts with `make ha` and install the
[local dependencies](cluster.md). The native tests use one Mac or Linux
host. Each service has its own PostgreSQL writer, synchronous standby
and cascading replica. Run the following from the parent directory.

```sh
pair() {
    entry=$1
    shift
    dir=$(mktemp -d /tmp/load.XXXXXXXX) || return 1
    printf 'Results in %s\n' "$dir"
    python3 -B "resumable-file-transfer/cluster/$entry.py" --pair "$dir" "$@" \
        >"$dir/files.json" 2>"$dir/files.log" &
    left=$!
    python3 -B "peer-directory/cluster/$entry.py" --pair "$dir" "$@" \
        >"$dir/peers.json" 2>"$dir/peers.log" &
    right=$!
    failed=0
    wait "$left" || failed=1
    wait "$right" || failed=1
    return "$failed"
}

pair ingress_load --tenants 10000 --rate 40 --seconds 300 --workers 16
```

Each run creates fresh credentials, databases and certificates.
Check the exit status and both `result.json` files.
The scheduling windows in the five-minute tests must overlap for at
least 270 seconds. A pass requires all 12,000 workflows per service,
10,000 successful tenants and exact counts for all three backends.
The command deadline is five seconds. Each workflow gets fifteen seconds
from its scheduled start, including queue time.

### Withdraw and replace an ingress

The client reaches NGINX over a private Unix socket. HAProxy routes
each command to C, Go or Rust. At one minute the controller removes the
active socket name. Only a failed connect before TLS can switch the
command to the survivor. The old stack drains before it stops. NGINX
can log a missing socket when it tries to remove the same name on exit.

At 195 seconds the controller builds a replacement. It verifies that
each backend carried traffic while the original stack was down and
that the three proxies have no sessions left at retirement. The client
keeps its original deadlines through the switch. The timer to the first
survivor reply includes the wait for a new connection attempt.

Each stack records route status, authenticated probes, replication and
host load. A missing source, an unhealthy sample or a gap over 2.5 seconds
fails the trial. If a database sample times out, the monitor opens a
new connection at the next scheduled sample. The failed sample still
counts. After both clients drain, the standby must replay through
a position captured on the writer. The file check hashes every object
in page order. The directory check compares every resident generation
against client receipts.

The native drills use 16 MiB log segments, 8 MiB of WAL buffers and a
one-second standby status interval. On macOS the lab skips zero filling
and recycling. Leave space for new segments. Both load tests allow the
first committer to wait four milliseconds to share a flush. Even a lone
transaction pays the delay before waiting for synchronous replay.
See PostgreSQL's [WAL settings](https://www.postgresql.org/docs/18/runtime-config-wal.html)
and [standby settings](https://www.postgresql.org/docs/18/runtime-config-replication.html).

This measures a controlled withdrawal with a shared database. The
listener stays alive for connected clients during the drain. Abrupt
connection resets, external load balancers and DNS convergence require
other tests.

### Stop the writer

```sh
pair writer_load --seconds 120
```

This diagnostic starts 40 workflows a second per service with one
tenant per arrival. It requests immediate PostgreSQL shutdown at the
midpoint while the scheduler continues. The controller confirms that
the old writer has stopped before promotion and requires a synchronous
standby before switching the application socket.

Check `receipts_matched` and `all_workflows_ok` separately. A lost
workflow causes a nonzero exit even when the promoted writer and standby
match all receipts.
Inspect `writer`, `standby` and `events.jsonl`. A late acknowledgment
fails its deadline and still binds the recovered state. If a write
loses its reply, the audit allows only the state before or after that
particular write. It never resends the command.

Measure the time to the first completion from a workflow that started
after rerouting. One-second samples can miss an entire interruption,
so use the client outcomes to assess availability. This test covers process loss on a
shared host. A [guest partition](hosts.md) exercises a different fault.
