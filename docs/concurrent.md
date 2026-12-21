# Run both services on one host

Running the two services together changes how much CPU time and storage
bandwidth each guest can use. The two clients open a fresh
TLS connection for every command. A directory handoff takes eleven
commands. The file workflow needs eight, plus a second download request
for the largest payloads.

Use the [guest drill](hosts.md) to prepare the Debian image. Run
`make ha` in both checkouts. Keep separate database clusters for
[resumable-file-transfer](https://github.com/salmad3/resumable-file-transfer)
and [peer-directory](https://github.com/salmad3/peer-directory).

See [the follow-up trials](under-load.md) for sustained traffic after
promotion, ingress replacement during traffic and sudden writer loss.
All three schedule 40 starts per second per service.

## Both services sustained 20 starts per second

A single M3 Max with 36 GB of memory ran both services. Each client
scheduled one workflow per tenant over 500 seconds. The two scheduling
windows overlapped for at least 499.72 seconds by the controller's
estimate. Each generator used 16 workers. Both ran after promotion,
with one ingress per service. The
[two-ingress test](cluster.md#budget-connections-across-both-routes)
ran separately.

| Verified result | File transfer | Peer directory |
| --- | ---: | ---: |
| Completed workflows | 10,000 | 10,000 |
| Missed starts | 0 | 0 |
| Timed TLS commands | 80,500 | 110,000 |
| Workflow latency, p95 | 61.6 ms | 42.5 ms |
| Workflow latency, p99 | 107.3 ms | 71.1 ms |

The file audit matched 10,000 digests over 786,612,000 restored bytes.
The directory matched 10,000 lease generations before quarantine.
After recovery, no old fleet lease remained valid.

The [measurements](../bench/concurrent.json) cover one trial per
sustained rate. The two trials differ in duration, payload volume
and instrumentation. They establish one passing workload on this
machine. They leave the maximum sustainable rate open.

## Missed starts at 40 per second

In an earlier run on the same Mac, both clients kept up with 40
starts per second each for the first 150 seconds. Both had 16 workers
and 10,000 tenants. By the fifth minute, each client had almost 32
outstanding workflows at the typical checkpoint.

| Five minutes at 40 starts/s each | File transfer | Peer directory |
| --- | ---: | ---: |
| Verified workflows out of 12,000 | 10,479 | 10,340 |
| Full queue | 1,429 | 1,527 |
| Scheduler over 50 ms late | 92 | 133 |
| First checkpoint with a missed start | 169 s | 184 s |
| Timed TLS commands | 84,355 | 113,740 |

Every admitted workflow completed. Of the 3,181 missed starts, 3,088
fell in the final 90 seconds. The trial failed and stopped before
backup. The intervals group workflows by scheduled start. Each
group's latency includes dispatch delay and excludes missed starts.

During seconds 240 through 269, the median authenticated probe took
60 ms for files and 33 ms for the directory, up from 4.6 ms and 3.4 ms
in the opening 30 seconds. These probes bypass the workload queues.
The monitors recorded 1,800 successes and no failures. The proxy counters
matched the clients, and no route sample showed a withdrawal.

The Mac's one-minute load average peaked near 55. The measurements
show delays outside the clients but cannot separate CPU scheduling,
storage, guest networking or replication costs. Raising the queue limit
could add waiting time without increasing throughput.

Earlier runs exposed two different problems. The Mac ran out of source
ports. After the SSH forward switched to a Unix socket, the next run
lost routes when health checks failed. Neither run retained final
client counts. The instrumented run above showed neither failure.
It preceded the overlap check and the change to write checkpoints
after dispatch. Its client logs place both schedules in the same
five-minute window.

## Compare arrival rates

The following commands expect both repositories under the current
directory. Adjust the two paths to match the checkouts. Allow room for
eight guest disks and both backups. Both controllers check for 32 GiB
free before either boots, or 44 GiB with `--separate-wal` to cover
four additional log disks. Monitor the shared volume throughout the run.

```sh
lab="$HOME/shard-lab"
image="$lab/template.qcow2"
files="$PWD/resumable-file-transfer"
peers="$PWD/peer-directory"

paired_trial() {
    run=$(mktemp -d /tmp/paired.XXXXXXXX) || return 1
    printf 'Evidence directory %s\n' "$run"
    (
        cd "$files" || exit 1
        python3 -B cluster/partition.py --image "$image" \
            --firmware "$lab/efi.fd" --pair "$run" "$@"
    ) >"$run/files.json" 2>"$run/files.log" &
    left=$!
    (
        cd "$peers" || exit 1
        python3 -B cluster/partition.py --image "$image" \
            --firmware "$lab/efi.fd" --pair "$run" "$@"
    ) >"$run/peers.json" 2>"$run/peers.log" &
    right=$!
    failed=0
    wait "$left" || failed=1
    wait "$right" || failed=1
    return "$failed"
}

paired_trial --screen --tenants 50 --seconds 10
```

Both controllers run their partition and promotion checks first. After
fencing the old writers, six guests remain. At each rate, the file client
runs alone, the directory client runs alone, then both run together.
Each step takes ten seconds. The rates are 5, 10, 20, 30 and 40 starts
per second per active client. The same guests stay up. File data
accumulates between steps. The comparison stops on a failed step and
skips backup and restore.

Use a fresh pair for sustained traffic. This example schedules one
workflow per tenant. Interrupt both controllers if the host runs low on
memory or disk space. Keep the evidence from failed attempts.

```sh
paired_trial --tenants 10000 --seconds 500 --rate 20
```

The [coordinator](../cluster/paired.py) requires a fresh acknowledgment
from the other lab before a simultaneous step. It records each command's
start and finish on the Mac's monotonic clock. The guest supplies its
elapsed time, capped at the last scheduled arrival. Assigning all the
remaining time to startup gives the latest possible start. Assigning it
to teardown gives the earliest finish. The two intervals must overlap
for at least 90% of the requested duration. This checks the scheduling
windows and assumes guest clocks advance at the host's rate. It cannot
establish continuous traffic or simultaneous individual commands.

Both generators must drain before restoration begins. A successful
sustained trial also requires the [backup audit](restore.md). Check
both exit codes and both reports. If only one service finishes its audit,
its report retains the local result with `pair_completed` set to false.
If the peer fails earlier, check the local client checkpoints.

### Why ten seconds can mislead

The first comparison completed every step. It preceded the overlap
check. In the next comparison, the directory missed two starts while
running alone at 40 per second. Its client exceeded the 50 ms dispatch
limit twice in the final second. All 398 admitted workflows completed.
The comparison stopped before the two clients could run together at 40.

The directory's 95th percentile at that step rose from 40 ms in the
first comparison to 441 ms in the second. The Mac's one-minute load
average ranged from 7.8 to 8.2 during the first step at that rate and
21.5 to 25.4 during the second. Both sets of guests were running, and
earlier steps had already added data. These short runs cannot isolate
the cost of the companion workload.

With fresh guests and the same limits, the third comparison completed
all steps. Both clients passed their ten-second step together at 40 per
second. The longer trial at that rate still failed.

## Find where progress stopped

Each controller records measurements in its own subdirectory. Screening runs add
one directory per active step. Timestamps on the controller and in the
VMs can differ. Compare changes over an interval before inferring order.

| Evidence | What to look for |
| --- | --- |
| `client.log` | [Checkpoints](checkpoints.md) preserve the latest arrival, completion, drop and failure counts. SSH diagnostics can appear alongside them. |
| `client.json` | Per-command connect, TLS and request-to-EOF times for complete replies within deadline. Client totals before the controller validates the enclosing experiment. Check the proxy counters and the number of tenants reached. |
| `routes.jsonl` | HAProxy's view of the three backends. A sample can miss a brief withdrawal. Keep the proxy log. |
| `probes.jsonl` | Authenticated checks, start delay and failures by backend. Only changes after the initial baseline belong to the workload. |
| `replication.jsonl` | Synchronous standby state, sent, flushed and replayed log positions, service sessions and replication waiters. Query age includes work before the wait. The PostgreSQL 17 guests also report WAL writes, sync times, checkpoints and vacuum activity. |
| `host.jsonl` | Host load averages and sampler delay. Capture paging rates, CPU use and disk latency separately. |

A late arrival misses its dispatch deadline by more than 50 ms. A full
queue means the generator already has twice as many outstanding jobs as
workers. With 16 workers and 40 starts per second, a sustained mean above
400 ms of occupied worker time per workflow exceeds the available worker
time. End-to-end latency includes dispatch delay, so it cannot by itself
establish worker utilization.

The monitor schedules the next probe from the actual start of the
previous one. Compare counter changes across the measured interval.
In the 500-second trial the counters advanced 499 times per file server
and 500 times per directory server. No failure counter increased. A
checkpoint samples pending work near dispatch. It cannot tell how long
a worker was busy between samples.

A failed scrape, stale probe, missing synchronous standby, closed route
or observation gap over 2.5 seconds invalidates the measurement. Preserve
the client totals and report the failure. Never infer lost writes from a
missing report.
