# Diagnose an interrupted workload

Add `--checkpoint` to a [fleet trial](fleet.md) to keep the last client
counts if the process stops before it writes the final report. Both
`local` and `run` accept the option.

```sh
trial=$(mktemp -d)
python3 -B bench/fleet.py local --tenants 50 --rate 5 --seconds 10 \
  --checkpoint "$trial/client.jsonl" > "$trial/report.json"
```

The client creates a new file with mode 0600 and refuses to replace an
existing path. It flushes each line to the operating system. A power cut
can still lose buffered writes. To collect progress on another machine,
use `--checkpoint-stderr` alone or alongside the file. Each mirrored line
starts with `checkpoint ` followed by the same JSON object. Drain stderr
continuously. One thread writes the snapshots in order. If eight writes
are outstanding when the next snapshot is due, the trial fails. The
client waits for the writer at shutdown. Use an external timeout if
the reader can stall indefinitely. The guest drill sets one.

The report counts completed writes in `checkpoint_writes`. Compare
`checkpoint_delay_ms` (time waiting for the writer) with
`checkpoint_write_ms` (encoding and output). A slow reader can delay
delivery even when the client schedules arrivals on time.

## Read the last complete line

A trial starts with its planned rate, duration, worker count and tenant
count. Group records by `run_id`. The scheduler samples about once per
second while issuing work and waiting for the last replies. A gap can
indicate a late scheduler. Use `elapsed_seconds` for intervals within a
run and check clock offsets before comparing `unix_time` across hosts.

Each sample accounts for all scheduled arrivals so far. The completed
total includes both successful and failed workflows. Dropped arrivals
fail the trial and remain in the scheduled total. Only completed
workflows contribute to latency distributions.

```text
scheduled = completed + dropped + pending
```

The client counts commands only when it collects the workflow result,
so pending work can hide commands already sent.

| Last phase | What the client recorded |
| --- | --- |
| `start` or `running` | The last observed totals while the trial was in progress. |
| `drained` | All outcomes, before the last HAProxy scrape. |
| `aborted` | The trial stopped early. Pending work has an unknown outcome. |
| `final` | Client totals and the result of any requested routing checks. |

Only accept a trial with a successful exit and `passed: true` in the
final report. Check `metrics_verified` before claiming coverage of all
three servers. An external run without `--proxy-metrics` can verify
client workflows alone.

Use the [current proxy configuration](../ops/README.md). Both scrapes
must include session counts for `c`, `go`, `rust` and `refusal`.
If the initial scrape fails, the client sends no workload.
If the last scrape fails, the report preserves client results, sets
`passed` to false and explains the failure in `metrics_error`. A decrease
in a counter invalidates the run. Keep the exporter dedicated to the
trial because unrelated sessions can also invalidate the comparison.

## Separate dispatch from work

The client measures `workflow_ms` from the scheduled arrival and
`dispatch_ms` from that same arrival until a worker starts. After the
pool drains, it subtracts dispatch from each matching workflow before
computing the mean and percentiles in `worker_ms`. This time includes
network and database waits. Subtracting two percentiles would mix
different workflows.

The full report and each 30-second interval include completed attempts,
even when the operation failed. Each interval groups attempts by their
scheduled arrival. A dropped slot never occupied a worker. If every
slot dropped, `worker_ms` is null.

At 40 workflows per second, 16 workers can sustain a mean of at most
400 ms per workflow over time. A short burst can still fill the queue
even when the overall mean is lower. Check `queue_full`, `scheduler_late`
and the number pending alongside the timing distributions.

## Locate failures

Use `failed_steps` to identify where workflows ended. The `io_causes`
counts break down `failures.transport_or_io`. For example,
`local_address` points to an address allocation error on the generator,
`empty_reply` means the stream ended without a response, and
`backend_io` means the client received `ERR IO`. Compare those counts
with readiness and replication samples before assigning a cause.

A complete `ERR NOROUTE` increments `failures.no_route`. Compare it with
`refusal_sessions`, the number of connections HAProxy sent to its
refusal listener. Even one such connection fails the route check. Only
C, Go and Rust sessions count toward `routed_sessions`.

Timeouts have separate counters. The client never retries a failed
command, since a missing reply can hide a committed write.
