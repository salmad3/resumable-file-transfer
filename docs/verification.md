# Verification

The C, Go and Rust servers implement one protocol independently. Each
runs against the same Python clients and socket tests. The
[Ubuntu runs](https://github.com/salmad3/resumable-file-transfer/actions/workflows/verify.yml)
show which commits passed the [CI checks](../.github/workflows/verify.yml).

## Build from a fresh checkout

Use macOS or Linux with IPv4 loopback. The server needs an effective
soft descriptor limit of at least 256. For the full burst trial, use 4096 or higher.
The local measurements used macOS 27.3 on Apple silicon. CI runs on
Ubuntu 24.04.

| Component | Reference setup |
| --- | --- |
| C | C17, Apple Clang 15, Make, pkg-config, OpenSSL 3.6.2 |
| Go | Go 1.27.4, standard library, race detector with a C compiler |
| Rust | Rust 1.99.1, Cargo, rustfmt, Clippy and the committed lockfile |
| Tests | Python 3.14.4, standard library, OpenSSL 3 CLI |
| TLS exercise | NGINX with the stream and stream TLS modules |

Use `pkg-config --modversion libcrypto` to check the C dependency. Cargo
may need network access to fetch the locked crates on the first build.
Run the commands at the repository root.

```sh
make ports
make verify
make edge
```

## Check replication separately

`make verify-ha` builds the three database adapters with libpq, pgx and
tokio-postgres. It tests interrupted commits, checks Prometheus rules and
runs the [three-node drill](cluster.md) behind HAProxy. Each database
process uses a private Unix socket. See the [traffic driver](../bench/sustain.md)
for the measurement method.

`make instrument-ha` repeats the PostgreSQL interruption tests with the C
sanitizer build and the Go race detector. CI enables both address and
undefined behavior checks. The login warning fixture requires PostgreSQL
17 or later. The other interruption tests also run on PostgreSQL 16.

Run `make verify-recovery` to check both ingress paths, fencing,
[backup restoration](restore.md), [archive recovery](site-recovery.md)
and a short [TLS workload](fleet.md).
CI runs these checks on Ubuntu. The [four-guest drill](hosts.md) runs
separately on Apple silicon and needs a prepared Debian image.

## Choose a check

| Command | What it exercises |
| --- | --- |
| `make test-c` | C server, enrollment, protocol and client behavior |
| `make test-go` | Go vet, unit tests and the socket suite |
| `make test-rust` | Rust formatting, Clippy, unit tests and the socket suite |
| `make compare` | [Cross-language checks](../tests/compare.py) on independent processes |
| `make mutations` | [Deliberate changes](../tests/mutations.py) that must fail for the expected reason |
| `make sanitize` | C with UndefinedBehaviorSanitizer by default |
| `make race` | Go unit tests and socket suite with the race detector |
| `make edge` | Each implementation behind a [local TLS proxy](../tests/edge.py) |
| `make bench` | [Tenant workload and connection burst](scale.md) |

Use `make sanitize SANITIZERS=address,undefined` with compatible compiler
runtimes. On the reference Mac the two sanitizer suites ran separately.
The AddressSanitizer run used Clang 19 and the runtime bundled with the
local Rust toolchain.

Store live data outside `build/` because `make clean` removes that
directory. Cargo keeps its own cache under `rust/target/`.

## When a reply disappears

The [TLS test](../tests/edge.py) also starts a one-shot TLS listener.
It forwards a request to abort a staged upload, waits for success and
closes the connection without returning the reply. The CLI must exit with
recovery advice. A separate request through NGINX confirms that the
upload is gone.

## Check the boundaries

With a limit of 256 descriptors, each child server can hold 64 incomplete
headers. The [admission tests](../tests/test_transport_pressure.py)
fill that budget, expect `BUSY` on the next connection and finish a
previously accepted request before checking that the listener recovers.
The [transport suite](../tests/test_transport.py) sends a byte every
quarter second to check that a slow client cannot extend its deadline.

A paused server or an overloaded client can affect timing on a shared
host. The runs leave service levels and recovery after physical host failure
unverified.

## Storage checks

`make verify` also runs `make disk-faults`. The [fault tests](../tests/disk_faults.py)
intercept specific calls in a disposable C build. They cover partial
writes, a failed rollback and errors between publication and cleanup.
The [storage suite](../tests/test_storage.py) exercises process death,
concurrent writers, quota accounting and a file size limit in each
language. The comparison reads back a 64 MiB object in reverse chunk
order, using a different byte pattern at each offset.

The [sync study](sync.md) runs separately on macOS. Neither the study
nor a forced process exit simulates power loss.
