# What happens when tenants share a server?

Each implementation ran once with 10,000 tenant credentials. All three
completed the workload without a retry. A separate burst released 1,000
readers on distinct connections. The server returned the expected result
to every reader on the first attempt in each run.

[Raw measurements](../bench/scale.json) · [Driver](../bench/scale.py) · [Checks](../bench/workload.py)

## Workload

The first phase writes a different 4 KiB object for every tenant. Every
tenant has one storage slot. Once all writes finish, each tenant reads
back its own bytes twice and requests the next tenant’s digest twice.
The latter requests must return `ERR MISSING`. Starting the reads after
the final upload rules out a miss caused by an unfinished neighbor.

The driver runs 32 closed-loop client threads on the same machine as the
server. Each request opens a TCP connection on loopback. Latency includes
connection setup, the response body and connection close. The driver
computes the nearest-rank percentiles separately for each phase.
Throughput covers both phases and includes client scheduling and checks.

| Server | Publish p99 | Read and miss p99 | Requests/s | Elapsed |
| --- | ---: | ---: | ---: | ---: |
| C | 692.17 ms | 6.13 ms | 721 | 69.37 s |
| Go | 748.03 ms | 8.15 ms | 743 | 67.26 s |
| Rust | 316.34 ms | 6.30 ms | 795 | 62.90 s |

All three servers requested device flushes on this Mac. The separate
[sync experiment](sync.md) measures the cost of that choice in two
builds of the Go server. A single run per server cannot establish a
performance ranking.

## A burst of readers

The driver opens 1,000 sockets and sends one authenticated read per
tenant, withholding the last LF. While those headers remain incomplete,
another tenant issues a complete read. The driver then sends all missing
line endings in a loop. It checks each reply against the expected
tenant. Only an explicit `ERR BUSY` on a read qualifies for a retry.
A disconnect or an unexpected reply fails the run. The burst falls
outside the throughput figures above.

| Server | Independent read | Send all line endings | Collect all first replies |
| --- | ---: | ---: | ---: |
| C | 0.40 ms | 5.76 ms | 20.26 ms |
| Go | 0.25 ms | 5.18 ms | 32.47 ms |
| Rust | 0.63 ms | 5.90 ms | 22.47 ms |

Both burst intervals start when the driver begins releasing the readers.
The server can complete early reads while later ones are still arriving.
The service has 32 workers. The test keeps 1,000 connections open and
places their requests close together.

## Reproduce the trial

Run the following command with a descriptor limit of at least 4096
and room for fresh temporary data.

```sh
make bench BENCH_ARGS="--tenants 10000 --workers 32 --rounds 2 --headers 1000"
```

The recorded runs used macOS 27.3 on Apple silicon with 14 logical CPUs,
Python 3.14, Go 1.27.4 and Rust 1.99.1. The C build used the system
compiler and OpenSSL 3.6.2. The memory sample in the JSON is the resident
set after the workload. Peak usage can be higher.

Each result describes a short run on a shared development machine. Client
and server compete for CPU. Idle time between requests depends on response
time. The runs exclude TLS, physical networks and failover. They establish
that the tested workloads completed. Production sizing needs a traffic
distribution, sustained arrival rates and service objectives.
